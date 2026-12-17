/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.wayang.core.optimizer.costs.learned;

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Label;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import java.io.InputStream;
import java.lang.invoke.SerializedLambda;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;

/**
 * Reads the bytecode of a user-defined function (without running it) and decides whether its cost has to be
 * measured: the static half of "static analysis + profiling" for the {@code udf_ns_per_row} feature.
 *
 * <p>The function's body is found through {@link SerializedLambda} (all of Wayang's function interfaces are
 * serializable) or, for a class implementing the interface, its {@code apply}/{@code test} method. Calls into the
 * user's own classes are followed; calls into the JDK and the Scala library are not followed but labelled
 * (string scanning, number parsing, regex, dates, collections, ...). Calls through a function the UDF captured
 * (e.g. the Scala API's wrapper around a Scala lambda) are followed into that function.</p>
 *
 * <p>Result:</p>
 * <ul>
 *   <li>{@link Kind#TRIVIAL}: no loops and only cheap calls (field access, arithmetic, boxing, small objects).
 *       Its cost is a few tens of ns per row. Profiled once; the result is reused for the same code on any input.
 *       If its input cannot be sampled, the cost is estimated from the instruction and allocation counts.</li>
 *   <li>{@link Kind#FIXED}: no loops and nothing whose cost depends on the data, but not trivial (other library
 *       calls, long code). Profiled once; the result is reused for the same code on any input.</li>
 *   <li>{@link Kind#DATA_DEPENDENT}: loops, or calls whose cost grows with the data (strings, parsing, regex,
 *       dates, collections). Profiled on a sample; the result is reused only for the same code and input.</li>
 *   <li>{@link Kind#UNKNOWN}: part of the code could not be read or resolved. Profiled, never reused.</li>
 * </ul>
 */
public final class UdfStaticAnalysis {

    public enum Kind {TRIVIAL, FIXED, DATA_DEPENDENT, UNKNOWN}

    /** What a call into the JDK / Scala library costs, by kind. */
    enum Call {CHEAP, SCAN, PARSE, REGEX, DATE, STRING_BUILD, COLLECTION, IO, LIBRARY}

    static final int MAX_METHODS = 200;
    static final int MAX_DEPTH = 12;
    static final int TRIVIAL_MAX_INSTRUCTIONS = 300;
    private static final double[] TRIVIAL_FIT = {16.3, 0.11, 15.2};

    /** Static cost of a trivial function, in the probe's units (ns per call, fastest round after JIT). */
    // Fallback only (a trivial function is profiled when its input can be sampled). Fitted (least squares, weighted by
    // configs) to the probe on the 150 trivial functions of the server data (Xeon Silver 4314, 2.7 GHz, Dec 2026):
    // median error 1.75x. The earlier fit on 7 TPC-H UDFs measured on a laptop was 5x too low on the server.
    static final double TRIVIAL_BASE_NS = TRIVIAL_FIT[0];
    static final double TRIVIAL_NS_PER_INSTRUCTION = TRIVIAL_FIT[1];
    static final double TRIVIAL_NS_PER_ALLOCATION = TRIVIAL_FIT[2];

    private static final Set<Call> DATA_DEPENDENT_CALLS = Collections.unmodifiableSet(new HashSet<>(List.of(
            Call.SCAN, Call.PARSE, Call.REGEX, Call.DATE, Call.STRING_BUILD, Call.COLLECTION, Call.IO)));

    private UdfStaticAnalysis() {
    }

    /** Outcome of the analysis of one function. */
    public static final class Result {
        public final Kind kind;
        public final int instructions;
        public final int loops;
        public final int allocations;
        public final int methods;
        public final Map<Call, Integer> calls;
        public final List<String> unresolved;
        /** Hash of the code (all classes read) and the captured values: the cache key of the function. */
        public final String hash;

        Result(Kind kind, int instructions, int loops, int allocations, int methods, Map<Call, Integer> calls,
               List<String> unresolved, String hash) {
            this.kind = kind;
            this.instructions = instructions;
            this.loops = loops;
            this.allocations = allocations;
            this.methods = methods;
            this.calls = calls;
            this.unresolved = unresolved;
            this.hash = hash;
        }

        /** Estimated ns per call for a {@link Kind#TRIVIAL} function. */
        public double staticNsPerRow() {
            return TRIVIAL_BASE_NS + TRIVIAL_NS_PER_INSTRUCTION * this.instructions
                    + TRIVIAL_NS_PER_ALLOCATION * this.allocations;
        }

        public String summary() {
            final StringJoiner calls = new StringJoiner(" ");
            this.calls.forEach((c, n) -> calls.add(c.name().toLowerCase() + "=" + n));
            String s = String.format("%d instr, %d loops, %d alloc, %d methods, calls{%s}",
                    this.instructions, this.loops, this.allocations, this.methods, calls);
            if (!this.unresolved.isEmpty()) s += ", unresolved " + this.unresolved.subList(0, Math.min(3, this.unresolved.size()));
            return s;
        }
    }

    /** Analyses {@code function}; never throws (failures give {@link Kind#UNKNOWN}). */
    public static Result analyze(Object function) {
        final Walker w = new Walker();
        try {
            w.function(function, 0);
        } catch (RuntimeException | LinkageError e) {
            w.unresolved.add("error " + e);
        }
        return w.result();
    }

    // ------------------------------------------------------------------------------------------------------------

    private static final class Invoke {
        final int opcode;
        final String owner, name, desc;

        Invoke(int opcode, String owner, String name, String desc) {
            this.opcode = opcode;
            this.owner = owner;
            this.name = name;
            this.desc = desc;
        }
    }

    private static final class ClassInfo {
        final byte[] bytes;
        String superName;
        String[] interfaces = new String[0];
        final Map<String, Integer> methods = new HashMap<>();

        ClassInfo(byte[] bytes) {
            this.bytes = bytes;
        }
    }

    private static final class Walker {
        int instructions, loops, allocations;
        final EnumMap<Call, Integer> calls = new EnumMap<>(Call.class);
        final List<String> unresolved = new ArrayList<>();
        final Set<String> visitedMethods = new HashSet<>();
        final Set<String> hashedClasses = new HashSet<>();
        final Set<Object> visitedFunctions = Collections.newSetFromMap(new IdentityHashMap<>());
        final List<Object> captured = new ArrayList<>();
        final Map<String, ClassInfo> classes = new HashMap<>();
        final MessageDigest digest;
        ClassLoader loader;

        Walker() {
            try {
                this.digest = MessageDigest.getInstance("SHA-256");
            } catch (java.security.NoSuchAlgorithmException e) {
                throw new IllegalStateException(e);
            }
        }

        Result result() {
            int dataDependent = 0;
            for (Call c : DATA_DEPENDENT_CALLS) dataDependent += this.calls.getOrDefault(c, 0);
            final Kind kind;
            if (!this.unresolved.isEmpty()) kind = Kind.UNKNOWN;
            else if (this.loops > 0 || dataDependent > 0) kind = Kind.DATA_DEPENDENT;
            else if (this.calls.getOrDefault(Call.LIBRARY, 0) > 0 || this.instructions > TRIVIAL_MAX_INSTRUCTIONS) kind = Kind.FIXED;
            else kind = Kind.TRIVIAL;
            final StringBuilder hex = new StringBuilder();
            for (byte b : this.digest.digest()) hex.append(String.format("%02x", b));
            return new Result(kind, this.instructions, this.loops, this.allocations, this.visitedMethods.size(),
                    this.calls, this.unresolved, hex.substring(0, 20));
        }

        void hash(String s) {
            this.digest.update(s.getBytes(StandardCharsets.UTF_8));
            this.digest.update((byte) 0);
        }

        void count(Call c) {
            this.calls.merge(c, 1, Integer::sum);
        }

        // ---- entry points ----

        void function(Object fn, int depth) {
            if (fn == null || !this.visitedFunctions.add(fn)) return;
            if (depth > MAX_DEPTH) {
                this.unresolved.add("depth");
                return;
            }
            final Class<?> cls = fn.getClass();
            if (this.loader == null) this.loader = cls.getClassLoader();
            final SerializedLambda lambda = serializedLambda(fn);
            if (lambda != null) {
                this.hash("lambda " + lambda.getImplClass() + "." + lambda.getImplMethodName()
                        + lambda.getImplMethodSignature() + " kind " + lambda.getImplMethodKind());
                for (int i = 0; i < lambda.getCapturedArgCount(); i++) this.capture(lambda.getCapturedArg(i));
                if ("<init>".equals(lambda.getImplMethodName())) this.allocations++;
                this.call(new Invoke(Opcodes.INVOKESTATIC, lambda.getImplClass(), lambda.getImplMethodName(),
                        lambda.getImplMethodSignature()), depth);
                return;
            }
            this.hash("class " + cls.getName());
            for (Class<?> c = cls; c != null && c != Object.class; c = c.getSuperclass()) {
                for (Field f : c.getDeclaredFields()) {
                    if (Modifier.isStatic(f.getModifiers())) continue;
                    try {
                        f.setAccessible(true);
                        this.capture(f.get(fn));
                    } catch (RuntimeException | IllegalAccessException e) {
                        this.unresolved.add("field " + f.getName());
                    }
                }
            }
            final Method entry = entryMethod(cls);
            if (entry == null) {
                this.unresolved.add("no entry method in " + cls.getName());
                return;
            }
            this.method(Type.getInternalName(entry.getDeclaringClass()), entry.getName(),
                    Type.getMethodDescriptor(entry), depth);
        }

        /** Records a captured value: its value goes into the hash (it can change the cost, e.g. a loop bound). */
        void capture(Object v) {
            if (v == null) {
                this.hash("null");
            } else if (v instanceof Number || v instanceof String || v instanceof Character || v instanceof Boolean
                    || v instanceof Enum) {
                this.hash(v.getClass().getName() + "=" + v);
            } else if (v.getClass().isArray()) {
                this.hash(v.getClass().getName() + "[" + java.lang.reflect.Array.getLength(v) + "]");
            } else {
                this.hash(v.getClass().getName().replaceAll("\\$\\$Lambda.*", "\\$\\$Lambda"));
                this.captured.add(v);
            }
        }

        // ---- calls ----

        void call(Invoke iv, int depth) {
            final Call lib = library(iv.owner, iv.name, iv.desc);
            if (lib != null) {
                this.count(lib);
                if (isBoxing(iv.owner, iv.name, iv.desc)) this.allocations++;
                return;
            }
            if (isFunctionInterface(iv.owner)) {
                this.dispatchToCaptured(iv, depth);
                return;
            }
            if (iv.opcode == Opcodes.INVOKESTATIC || iv.opcode == Opcodes.INVOKESPECIAL) {
                this.method(iv.owner, iv.name, iv.desc, depth);
                return;
            }
            final String impl = this.resolve(iv.owner, iv.name, iv.desc);
            if (impl == null) {
                this.dispatchToCaptured(iv, depth);
            } else if (isLibraryClass(impl)) {
                final Call c = library(impl, iv.name, iv.desc);
                this.count(c == null ? Call.LIBRARY : c);
            } else {
                this.method(impl, iv.name, iv.desc, depth);
            }
        }

        /** A call through an interface or abstract method: analyse the captured objects that can receive it. */
        void dispatchToCaptured(Invoke iv, int depth) {
            boolean any = false;
            for (Object o : new ArrayList<>(this.captured)) {
                if (!this.isInstance(o, iv.owner)) continue;
                any = true;
                if (serializedLambda(o) != null || isFunctionInterface(iv.owner)) {
                    this.function(o, depth + 1);
                } else {
                    final String impl = this.resolve(Type.getInternalName(o.getClass()), iv.name, iv.desc);
                    if (impl == null || isLibraryClass(impl)) this.function(o, depth + 1);
                    else this.method(impl, iv.name, iv.desc, depth + 1);
                }
            }
            if (!any) this.unresolved.add("call " + iv.owner + "." + iv.name);
        }

        boolean isInstance(Object o, String internalName) {
            try {
                final ClassLoader l = o.getClass().getClassLoader() != null ? o.getClass().getClassLoader() : this.loader;
                return Class.forName(internalName.replace('/', '.'), false, l).isInstance(o);
            } catch (ClassNotFoundException | LinkageError | RuntimeException e) {
                return false;
            }
        }

        // ---- methods ----

        void method(String owner, String name, String desc, int depth) {
            if (!this.visitedMethods.add(owner + "." + name + desc)) return;
            if (this.visitedMethods.size() > MAX_METHODS || depth > MAX_DEPTH) {
                this.unresolved.add("too deep at " + owner + "." + name);
                return;
            }
            final ClassInfo info = this.classInfo(owner);
            if (info == null) {
                this.unresolved.add("no bytecode for " + owner);
                return;
            }
            if (this.hashedClasses.add(owner)) this.digest.update(info.bytes);
            final Body body = new Body();
            final boolean[] found = {false};
            new ClassReader(info.bytes).accept(new ClassVisitor(Opcodes.ASM9) {
                @Override
                public MethodVisitor visitMethod(int access, String n, String d, String sig, String[] ex) {
                    if (!n.equals(name) || !d.equals(desc)) return null;
                    found[0] = true;
                    if ((access & (Opcodes.ACC_ABSTRACT | Opcodes.ACC_NATIVE)) != 0) {
                        Walker.this.unresolved.add("no code in " + owner + "." + name);
                        return null;
                    }
                    return body;
                }
            }, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
            if (!found[0]) {
                final String impl = this.resolve(owner, name, desc);
                if (impl != null && !impl.equals(owner)) {
                    if (isLibraryClass(impl)) {
                        final Call c = library(impl, name, desc);
                        this.count(c == null ? Call.LIBRARY : c);
                    } else {
                        this.method(impl, name, desc, depth);
                    }
                } else {
                    this.unresolved.add("no method " + owner + "." + name);
                }
                return;
            }
            for (Invoke iv : body.invokes) this.call(iv, depth + 1);
        }

        /** The class (owner or a superclass / default method) that implements name+desc, or null if abstract. */
        String resolve(String owner, String name, String desc) {
            for (String c = owner; c != null; ) {
                if (isLibraryClass(c)) return c;
                final ClassInfo info = this.classInfo(c);
                if (info == null) return null;
                final Integer access = info.methods.get(name + desc);
                if (access != null) {
                    return (access & (Opcodes.ACC_ABSTRACT | Opcodes.ACC_NATIVE)) != 0 ? null : c;
                }
                for (String itf : info.interfaces) {
                    if (isLibraryClass(itf)) continue;
                    final ClassInfo i = this.classInfo(itf);
                    final Integer a = i == null ? null : i.methods.get(name + desc);
                    if (a != null && (a & Opcodes.ACC_ABSTRACT) == 0) return itf;
                }
                c = info.superName;
            }
            return null;
        }

        ClassInfo classInfo(String internalName) {
            if (this.classes.containsKey(internalName)) return this.classes.get(internalName);
            ClassInfo info = null;
            final String resource = internalName + ".class";
            for (ClassLoader l : new ClassLoader[]{this.loader, Thread.currentThread().getContextClassLoader(),
                    UdfStaticAnalysis.class.getClassLoader()}) {
                if (l == null) continue;
                try (InputStream in = l.getResourceAsStream(resource)) {
                    if (in == null) continue;
                    info = new ClassInfo(in.readAllBytes());
                    break;
                } catch (java.io.IOException e) {
                    // try the next loader
                }
            }
            if (info != null) {
                final ClassInfo i = info;
                new ClassReader(i.bytes).accept(new ClassVisitor(Opcodes.ASM9) {
                    @Override
                    public void visit(int v, int access, String name, String sig, String superName, String[] itfs) {
                        i.superName = superName;
                        i.interfaces = itfs == null ? new String[0] : itfs;
                    }

                    @Override
                    public MethodVisitor visitMethod(int access, String n, String d, String sig, String[] ex) {
                        i.methods.put(n + d, access);
                        return null;
                    }
                }, ClassReader.SKIP_CODE | ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
            }
            this.classes.put(internalName, info);
            return info;
        }

        /** Counts the instructions of one method body and collects its calls. */
        private final class Body extends MethodVisitor {
            final Set<Label> seen = new HashSet<>();
            final List<Invoke> invokes = new ArrayList<>();

            Body() {
                super(Opcodes.ASM9);
            }

            private void backward(Label target) {
                if (this.seen.contains(target)) Walker.this.loops++;
            }

            @Override
            public void visitLabel(Label label) {
                this.seen.add(label);
            }

            @Override
            public void visitInsn(int opcode) {
                Walker.this.instructions++;
            }

            @Override
            public void visitIntInsn(int opcode, int operand) {
                Walker.this.instructions++;
                if (opcode == Opcodes.NEWARRAY) Walker.this.allocations++;
            }

            @Override
            public void visitVarInsn(int opcode, int var) {
                Walker.this.instructions++;
            }

            @Override
            public void visitTypeInsn(int opcode, String type) {
                Walker.this.instructions++;
                if (opcode == Opcodes.NEW || opcode == Opcodes.ANEWARRAY) Walker.this.allocations++;
            }

            @Override
            public void visitFieldInsn(int opcode, String owner, String name, String descriptor) {
                Walker.this.instructions++;
            }

            @Override
            public void visitMethodInsn(int opcode, String owner, String name, String descriptor, boolean itf) {
                Walker.this.instructions++;
                this.invokes.add(new Invoke(opcode, owner, name, descriptor));
            }

            @Override
            public void visitInvokeDynamicInsn(String name, String descriptor, Handle bsm, Object... args) {
                Walker.this.instructions++;
                final String b = bsm.getOwner();
                if (b.equals("java/lang/invoke/StringConcatFactory")) {
                    Walker.this.count(Call.STRING_BUILD);
                } else if (b.equals("java/lang/invoke/LambdaMetafactory")) {
                    // A lambda created inside the UDF: count the allocation and analyse its body.
                    Walker.this.allocations++;
                    if (args.length > 1 && args[1] instanceof Handle) {
                        final Handle h = (Handle) args[1];
                        this.invokes.add(new Invoke(Opcodes.INVOKESTATIC, h.getOwner(), h.getName(), h.getDesc()));
                    }
                } else if (!b.startsWith("scala/runtime/")) {
                    Walker.this.count(Call.LIBRARY);
                }
            }

            @Override
            public void visitJumpInsn(int opcode, Label label) {
                Walker.this.instructions++;
                this.backward(label);
            }

            @Override
            public void visitLdcInsn(Object value) {
                Walker.this.instructions++;
            }

            @Override
            public void visitIincInsn(int var, int increment) {
                Walker.this.instructions++;
            }

            @Override
            public void visitTableSwitchInsn(int min, int max, Label dflt, Label... labels) {
                Walker.this.instructions++;
                this.backward(dflt);
                for (Label l : labels) this.backward(l);
            }

            @Override
            public void visitLookupSwitchInsn(Label dflt, int[] keys, Label[] labels) {
                Walker.this.instructions++;
                this.backward(dflt);
                for (Label l : labels) this.backward(l);
            }

            @Override
            public void visitMultiANewArrayInsn(String descriptor, int numDimensions) {
                Walker.this.instructions++;
                Walker.this.allocations++;
            }
        }
    }

    // ---- helpers ----

    static SerializedLambda serializedLambda(Object fn) {
        if (fn == null) return null;
        for (Class<?> c = fn.getClass(); c != null && c != Object.class; c = c.getSuperclass()) {
            try {
                final Method m = c.getDeclaredMethod("writeReplace");
                m.setAccessible(true);
                final Object replacement = m.invoke(fn);
                return replacement instanceof SerializedLambda ? (SerializedLambda) replacement : null;
            } catch (NoSuchMethodException e) {
                // try the superclass
            } catch (ReflectiveOperationException | RuntimeException e) {
                return null;
            }
        }
        return null;
    }

    /** The method that implements the function interface in a (non-lambda) class. */
    static Method entryMethod(Class<?> cls) {
        for (String name : new String[]{"apply", "test", "call", "accept", "applyAsLong", "applyAsDouble", "applyAsInt"}) {
            for (Class<?> c = cls; c != null && c != Object.class; c = c.getSuperclass()) {
                for (Method m : c.getDeclaredMethods()) {
                    if (m.getName().equals(name) && !m.isBridge() && !m.isSynthetic()
                            && !Modifier.isStatic(m.getModifiers()) && !Modifier.isAbstract(m.getModifiers())) {
                        return m;
                    }
                }
            }
        }
        return null;
    }

    /** Boxing a primitive (Integer.valueOf(int), Scala's BoxesRunTime.boxToX): an allocation per call. */
    static boolean isBoxing(String owner, String name, String desc) {
        if (owner.equals("scala/runtime/BoxesRunTime")) return name.startsWith("boxTo");
        return name.equals("valueOf") && owner.startsWith("java/lang/") && desc.charAt(1) != 'L'
                && (owner.endsWith("Integer") || owner.endsWith("Long") || owner.endsWith("Double")
                || owner.endsWith("Float") || owner.endsWith("Short") || owner.endsWith("Byte")
                || owner.endsWith("Character"));
    }

    static boolean isLibraryClass(String owner) {
        return owner.startsWith("java/") || owner.startsWith("javax/") || owner.startsWith("jdk/")
                || owner.startsWith("sun/") || owner.startsWith("com/sun/") || owner.startsWith("scala/")
                || owner.startsWith("[");
    }

    static boolean isFunctionInterface(String owner) {
        return owner.startsWith("java/util/function/") || owner.matches("scala/Function\\d+")
                || owner.startsWith("org/apache/wayang/core/function/FunctionDescriptor$");
    }

    /** Cost kind of a call into the JDK or the Scala library; null for user code and function interfaces. */
    static Call library(String owner, String name, String desc) {
        if (isFunctionInterface(owner)) return null;
        if (owner.startsWith("[")) return Call.CHEAP;                       // array clone()
        if (owner.startsWith("scala/")) return scala(owner, name);
        if (!isLibraryClass(owner)) return null;
        final boolean stringArg = desc.substring(0, desc.indexOf(')') + 1).contains("Ljava/lang/String;");
        switch (owner) {
            case "java/lang/Object":
                return name.equals("<init>") || name.equals("getClass") ? Call.CHEAP : Call.SCAN;
            case "java/lang/String":
                switch (name) {
                    case "length": case "charAt": case "isEmpty": case "codePointAt":
                        return Call.CHEAP;
                    case "matches": case "replaceAll": case "replaceFirst":
                        return Call.REGEX;
                    case "valueOf": case "format": case "join": case "repeat": case "concat":
                        return Call.STRING_BUILD;
                    default:
                        return Call.SCAN;                                   // indexOf, substring, split, equals, ...
                }
            case "java/lang/Integer": case "java/lang/Long": case "java/lang/Double": case "java/lang/Float":
            case "java/lang/Short": case "java/lang/Byte": case "java/lang/Boolean":
                if (stringArg) return Call.PARSE;                           // parseX(String), valueOf(String)
                return name.equals("toString") ? Call.STRING_BUILD : Call.CHEAP;
            case "java/lang/Math": case "java/lang/StrictMath":
                return isCheapMath(name) ? Call.CHEAP : Call.LIBRARY;   // log, exp, pow, sin, ...: tens of ns each
            case "java/lang/Character": case "java/lang/Number": case "java/lang/Enum":
                return Call.CHEAP;
            case "java/lang/StringBuilder": case "java/lang/StringBuffer":
                return Call.STRING_BUILD;
            case "java/lang/System":
                return name.equals("arraycopy") ? Call.SCAN : Call.CHEAP;
            case "java/util/Objects":
                return name.startsWith("requireNonNull") || name.equals("isNull") || name.equals("nonNull")
                        ? Call.CHEAP : Call.SCAN;
            default:
                break;
        }
        if (owner.startsWith("java/util/regex/")) return Call.REGEX;
        if (owner.startsWith("java/time/") || owner.startsWith("java/text/") || owner.equals("java/util/Calendar")
                || owner.equals("java/util/GregorianCalendar") || owner.equals("java/util/Date")
                || owner.equals("java/util/TimeZone")) {
            return Call.DATE;
        }
        if (owner.startsWith("java/util/")) return Call.COLLECTION;
        if (owner.startsWith("java/io/") || owner.startsWith("java/nio/") || owner.startsWith("java/net/")) return Call.IO;
        return Call.LIBRARY;
    }

    /** Math methods that compile to a few machine instructions (sqrt is a CPU instruction too). */
    static boolean isCheapMath(String name) {
        switch (name) {
            case "abs": case "max": case "min": case "sqrt": case "floor": case "ceil": case "rint": case "round":
            case "signum": case "copySign": case "floorDiv": case "floorMod": case "addExact": case "subtractExact":
            case "multiplyExact": case "negateExact": case "incrementExact": case "decrementExact": case "toIntExact":
            case "fma": case "ulp": case "getExponent": case "nextUp": case "nextDown": case "toRadians":
            case "toDegrees": case "absExact": case "multiplyHigh": case "clamp":
                return true;
            default:
                return false;
        }
    }

    private static Call scala(String owner, String name) {
        if (owner.equals("scala/runtime/BoxesRunTime")) {
            return name.startsWith("boxTo") || name.startsWith("unboxTo") ? Call.CHEAP : Call.SCAN;
        }
        if (owner.matches("scala/Tuple\\d+.*") || owner.matches("scala/runtime/\\w*Ref") || owner.equals("scala/runtime/Statics")
                || owner.equals("scala/Product")) {
            return Call.CHEAP;
        }
        if (owner.startsWith("scala/math/package")) return isCheapMath(name) ? Call.CHEAP : Call.LIBRARY;
        if (owner.startsWith("scala/collection/immutable/StringOps") || owner.startsWith("scala/collection/StringOps")) {
            return Call.SCAN;
        }
        if (owner.equals("scala/Predef$")) {
            if (name.equals("augmentString") || name.startsWith("wrap") || name.equals("$conforms")
                    || name.equals("ArrowAssoc")) {
                return Call.CHEAP;
            }
            return name.startsWith("print") ? Call.IO : Call.LIBRARY;
        }
        if (owner.startsWith("scala/collection/")) return Call.COLLECTION;
        return Call.LIBRARY;
    }
}

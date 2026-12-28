package io.stratadb.client;

import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Pluggable document serializer/deserializer for {@link StrataKeyspace}, with a built-in
 * zero-dependency Java 21 {@code record} codec ({@link #forRecord(Class)}).
 */
public interface DocumentCodec<T> {
    int MAX_NESTING_DEPTH = 64;

    Object toJson(T value);

    T fromJson(Object raw);

    /** Creates a zero-dependency reflection codec for any Java 21 {@code record} type. */
    static <T extends Record> DocumentCodec<T> forRecord(Class<T> recordClass) {
        if (recordClass == null || !recordClass.isRecord()) {
            throw new StrataException(
                    "InvalidArgument",
                    "forRecord requires a non-null Java record class: " + recordClass);
        }
        RecordComponent[] components = recordClass.getRecordComponents();
        Constructor<T> ctor = resolveCanonicalConstructor(recordClass, components);

        return new DocumentCodec<>() {
            @Override
            public Object toJson(T value) {
                if (value == null) {
                    throw new StrataException(
                            "InvalidArgument",
                            "document value for " + recordClass.getSimpleName() + " must not be null");
                }
                return recordToJsonMap(value, components, 0);
            }

            @Override
            public T fromJson(Object raw) {
                return fromRecordMap(recordClass, components, ctor, raw, 0);
            }
        };
    }

    private static <T extends Record> Constructor<T> resolveCanonicalConstructor(
            Class<T> recordClass, RecordComponent[] components) {
        Class<?>[] paramTypes = new Class<?>[components.length];
        for (int i = 0; i < components.length; i++) {
            paramTypes[i] = components[i].getType();
        }
        try {
            Constructor<T> ctor = recordClass.getDeclaredConstructor(paramTypes);
            ctor.setAccessible(true);
            return ctor;
        } catch (NoSuchMethodException ex) {
            throw new StrataException(
                    "InvalidArgument", "no canonical constructor on " + recordClass.getName());
        }
    }

    private static Map<String, Object> recordToJsonMap(
            Record value, RecordComponent[] components, int depth) {
        if (depth > MAX_NESTING_DEPTH) {
            throw new StrataException("InvalidArgument", "document nesting exceeds maximum depth");
        }
        Map<String, Object> out = new LinkedHashMap<>(components.length);
        for (RecordComponent rc : components) {
            try {
                rc.getAccessor().setAccessible(true);
                Object fieldVal = rc.getAccessor().invoke(value);
                out.put(rc.getName(), toJsonValue(fieldVal, rc.getName(), depth + 1));
            } catch (InvocationTargetException ex) {
                Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
                throw new StrataException(
                        "InvalidArgument",
                        "failed to read field '"
                                + rc.getName()
                                + "': "
                                + (cause.getMessage() == null ? cause.toString() : cause.getMessage()));
            } catch (ReflectiveOperationException ex) {
                throw new StrataException("InvalidArgument", ex.getMessage());
            }
        }
        return out;
    }

    private static Object toJsonValue(Object value, String fieldName, int depth) {
        if (depth > MAX_NESTING_DEPTH) {
            throw new StrataException("InvalidArgument", "document nesting exceeds maximum depth");
        }
        if (value == null || value instanceof String || value instanceof Boolean) {
            return value;
        }
        if (value instanceof Double d) {
            if (!Double.isFinite(d)) {
                throw new StrataException(
                        "InvalidArgument", "non-finite double value in field '" + fieldName + "'");
            }
            return d;
        }
        if (value instanceof Float f) {
            if (!Float.isFinite(f)) {
                throw new StrataException(
                        "InvalidArgument", "non-finite float value in field '" + fieldName + "'");
            }
            return f;
        }
        if (value instanceof Number) {
            return value;
        }
        if (value instanceof Character c) {
            return c.toString();
        }
        if (value instanceof Enum<?> e) {
            return e.name();
        }
        if (value instanceof UUID u) {
            return u.toString();
        }
        if (value instanceof Record r) {
            return recordToJsonMap(r, r.getClass().getRecordComponents(), depth + 1);
        }
        if (value instanceof Collection<?> col) {
            List<Object> out = new ArrayList<>(col.size());
            for (Object item : col) {
                out.add(toJsonValue(item, fieldName, depth + 1));
            }
            return out;
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> out = new LinkedHashMap<>(map.size());
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (entry.getKey() == null) {
                    throw new StrataException(
                            "InvalidArgument", "null map key in field '" + fieldName + "'");
                }
                out.put(
                        String.valueOf(entry.getKey()),
                        toJsonValue(entry.getValue(), fieldName, depth + 1));
            }
            return out;
        }
        if (value.getClass().isArray()) {
            int len = Array.getLength(value);
            List<Object> out = new ArrayList<>(len);
            for (int i = 0; i < len; i++) {
                out.add(toJsonValue(Array.get(value, i), fieldName, depth + 1));
            }
            return out;
        }
        throw new StrataException(
                "InvalidArgument",
                "unsupported value type "
                        + value.getClass().getName()
                        + " in field '"
                        + fieldName
                        + "'");
    }

    private static <T extends Record> T fromRecordMap(
            Class<T> recordClass,
            RecordComponent[] components,
            Constructor<T> ctor,
            Object raw,
            int depth) {
        if (depth > MAX_NESTING_DEPTH) {
            throw new StrataException("Deserialization", "document nesting exceeds maximum depth");
        }
        if (!(raw instanceof Map<?, ?> map)) {
            throw new StrataException(
                    "Deserialization", "expected JSON object for " + recordClass.getSimpleName());
        }
        Object[] args = new Object[components.length];
        for (int i = 0; i < components.length; i++) {
            RecordComponent rc = components[i];
            args[i] =
                    coerce(
                            map.get(rc.getName()),
                            rc.getType(),
                            rc.getGenericType(),
                            rc.getName(),
                            depth + 1);
        }
        try {
            return ctor.newInstance(args);
        } catch (InvocationTargetException ex) {
            Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
            throw new StrataException(
                    "Deserialization",
                    "failed to construct "
                            + recordClass.getSimpleName()
                            + ": "
                            + (cause.getMessage() == null ? cause.toString() : cause.getMessage()));
        } catch (ReflectiveOperationException | IllegalArgumentException | ClassCastException ex) {
            throw new StrataException(
                    "Deserialization",
                    "failed to construct "
                            + recordClass.getSimpleName()
                            + ": "
                            + (ex.getMessage() == null ? ex.toString() : ex.getMessage()));
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Object coerce(
            Object val, Class<?> target, Type genericType, String fieldName, int depth) {
        if (depth > MAX_NESTING_DEPTH) {
            throw new StrataException("Deserialization", "document nesting exceeds maximum depth");
        }
        if (val == null) {
            if (target.isPrimitive()) {
                throw new StrataException(
                        "Deserialization",
                        "missing or null value for primitive field '" + fieldName + "'");
            }
            return null;
        }
        if (target == boolean.class || target == Boolean.class) {
            if (val instanceof Boolean b) {
                return b;
            }
            throw typeError(fieldName, "boolean", val);
        }
        if (target == String.class) {
            if (val instanceof String s) {
                return s;
            }
            throw typeError(fieldName, "string", val);
        }
        if (target == char.class || target == Character.class) {
            if (val instanceof String s && s.length() == 1) {
                return s.charAt(0);
            }
            throw typeError(fieldName, "single-character string", val);
        }
        if (target == byte.class || target == Byte.class) {
            return (byte) toExactRange(val, Byte.MIN_VALUE, Byte.MAX_VALUE, fieldName, "byte");
        }
        if (target == short.class || target == Short.class) {
            return (short) toExactRange(val, Short.MIN_VALUE, Short.MAX_VALUE, fieldName, "short");
        }
        if (target == int.class || target == Integer.class) {
            return (int) toExactRange(val, Integer.MIN_VALUE, Integer.MAX_VALUE, fieldName, "int");
        }
        if (target == long.class || target == Long.class) {
            return toExactLong(val, fieldName);
        }
        if (target == double.class || target == Double.class) {
            return toFiniteDouble(val, fieldName);
        }
        if (target == float.class || target == Float.class) {
            double d = toFiniteDouble(val, fieldName);
            float f = (float) d;
            if (!Float.isFinite(f)) {
                throw new StrataException(
                        "Deserialization", "float overflow for field '" + fieldName + "'");
            }
            return f;
        }
        if (target == UUID.class) {
            if (!(val instanceof String s)) {
                throw typeError(fieldName, "UUID string", val);
            }
            try {
                return UUID.fromString(s);
            } catch (IllegalArgumentException ex) {
                throw new StrataException(
                        "Deserialization", "invalid UUID in field '" + fieldName + "': " + s);
            }
        }
        if (target.isEnum()) {
            if (!(val instanceof String s)) {
                throw typeError(fieldName, target.getSimpleName() + " enum string", val);
            }
            try {
                return Enum.valueOf((Class<Enum>) target, s);
            } catch (IllegalArgumentException ex) {
                throw new StrataException(
                        "Deserialization",
                        "unknown enum constant '" + s + "' for field '" + fieldName + "'");
            }
        }
        if (target.isRecord()) {
            return fromNestedRecord((Class<? extends Record>) target, val, depth + 1);
        }
        if (target == List.class || target == Collection.class || target == Set.class) {
            return coerceCollection(val, target, genericType, fieldName, depth);
        }
        if (target == Map.class) {
            return coerceMap(val, genericType, fieldName, depth);
        }
        if (target.isInstance(val)) {
            return val;
        }
        throw typeError(fieldName, target.getSimpleName(), val);
    }

    private static <R extends Record> R fromNestedRecord(
            Class<R> nestedClass, Object val, int depth) {
        RecordComponent[] nestedComponents = nestedClass.getRecordComponents();
        Constructor<R> nestedCtor = resolveCanonicalConstructor(nestedClass, nestedComponents);
        return fromRecordMap(nestedClass, nestedComponents, nestedCtor, val, depth);
    }

    private static Object coerceCollection(
            Object val, Class<?> target, Type genericType, String fieldName, int depth) {
        if (!(val instanceof List<?> rawList)) {
            throw typeError(fieldName, "JSON array", val);
        }
        Type elemType =
                genericType instanceof ParameterizedType pt
                                && pt.getActualTypeArguments().length == 1
                        ? pt.getActualTypeArguments()[0]
                        : Object.class;
        Class<?> elemClass = rawClassOf(elemType);
        Collection<Object> out =
                target == Set.class ? new LinkedHashSet<>(rawList.size()) : new ArrayList<>(rawList.size());
        for (Object item : rawList) {
            out.add(coerce(item, elemClass, elemType, fieldName, depth + 1));
        }
        return out;
    }

    private static Object coerceMap(Object val, Type genericType, String fieldName, int depth) {
        if (!(val instanceof Map<?, ?> rawMap)) {
            throw typeError(fieldName, "JSON object", val);
        }
        Type valType =
                genericType instanceof ParameterizedType pt
                                && pt.getActualTypeArguments().length == 2
                        ? pt.getActualTypeArguments()[1]
                        : Object.class;
        Class<?> valClass = rawClassOf(valType);
        Map<String, Object> out = new LinkedHashMap<>(rawMap.size());
        for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
            out.put(
                    String.valueOf(entry.getKey()),
                    coerce(entry.getValue(), valClass, valType, fieldName, depth + 1));
        }
        return out;
    }

    private static Class<?> rawClassOf(Type type) {
        if (type instanceof Class<?> c) {
            return c;
        }
        if (type instanceof ParameterizedType pt && pt.getRawType() instanceof Class<?> c) {
            return c;
        }
        return Object.class;
    }

    private static long toExactRange(
            Object val, long min, long max, String fieldName, String targetName) {
        long lv = toExactLong(val, fieldName);
        if (lv < min || lv > max) {
            throw new StrataException(
                    "Deserialization",
                    "value " + lv + " out of range for " + targetName + " field '" + fieldName + "'");
        }
        return lv;
    }

    private static long toExactLong(Object val, String fieldName) {
        if (!(val instanceof Number n)) {
            throw typeError(fieldName, "integer", val);
        }
        if (n instanceof Long || n instanceof Integer || n instanceof Short || n instanceof Byte) {
            return n.longValue();
        }
        if (n instanceof BigInteger bi) {
            try {
                return bi.longValueExact();
            } catch (ArithmeticException ex) {
                throw new StrataException(
                        "Deserialization", "integer out of range in field '" + fieldName + "'");
            }
        }
        double dv = n.doubleValue();
        if (!Double.isFinite(dv)) {
            throw new StrataException(
                    "Deserialization", "non-finite number in field '" + fieldName + "'");
        }
        try {
            return BigDecimal.valueOf(dv).longValueExact();
        } catch (ArithmeticException ex) {
            throw new StrataException(
                    "Deserialization",
                    "expected exact integer for field '" + fieldName + "', got " + val);
        }
    }

    private static double toFiniteDouble(Object val, String fieldName) {
        if (!(val instanceof Number n)) {
            throw typeError(fieldName, "number", val);
        }
        double d = n.doubleValue();
        if (!Double.isFinite(d)) {
            throw new StrataException(
                    "Deserialization", "non-finite number in field '" + fieldName + "'");
        }
        return d;
    }

    private static StrataException typeError(String fieldName, String expected, Object actual) {
        return new StrataException(
                "Deserialization",
                "expected "
                        + expected
                        + " for field '"
                        + fieldName
                        + "', got "
                        + actual.getClass().getSimpleName());
    }
}

package com.omniguardy.streaminglab.experiment;

import java.util.HashMap;
import java.util.Map;

final class Options {

    private final Map<String, String> values = new HashMap<>();

    Options(String[] args) {
        for (String arg : args) {
            int separator = arg.indexOf('=');
            if (!arg.startsWith("--") || separator < 3 || values.putIfAbsent(
                    arg.substring(2, separator), arg.substring(separator + 1)) != null) {
                throw new IllegalArgumentException("Use distinct --name=value arguments: " + arg);
            }
        }
    }

    String take(String key, String fallback) {
        String value = values.remove(key);
        return value == null ? fallback : value;
    }

    int integer(String key, int fallback, int min, int max) {
        int value = Integer.parseInt(take(key, Integer.toString(fallback)));
        if (value < min || value > max) {
            throw new IllegalArgumentException("--" + key + " must be between " + min + " and " + max);
        }
        return value;
    }

    long longValue(String key, long fallback) {
        return Long.parseLong(take(key, Long.toString(fallback)));
    }

    boolean bool(String key, boolean fallback) {
        return switch (take(key, Boolean.toString(fallback))) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException("--" + key + " must be true or false");
        };
    }

    void assertConsumed() {
        if (!values.isEmpty()) {
            throw new IllegalArgumentException("Unknown settings: " + values.keySet());
        }
    }
}

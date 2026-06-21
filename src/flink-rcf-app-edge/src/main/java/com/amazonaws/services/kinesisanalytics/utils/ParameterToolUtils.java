/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.utils;

import com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime;
import org.apache.flink.api.java.utils.ParameterTool;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

public class ParameterToolUtils {

	public static class ParameterValidationException extends RuntimeException {
		private final List<String> errors;

		public ParameterValidationException(List<String> errors) {
			super(buildErrorMessage(errors));
			this.errors = errors;
		}

		public List<String> getErrors() {
			return errors;
		}

		private static String buildErrorMessage(List<String> errors) {
			StringBuilder sb = new StringBuilder();
			sb.append("Parameter validation failed with ").append(errors.size()).append(" error(s):\n");
			for (int i = 0; i < errors.size(); i++) {
				sb.append("  [").append(i + 1).append("] ").append(errors.get(i)).append("\n");
			}
			return sb.toString();
		}
	}

	public static class ParameterValidator {
		private final ParameterTool parameter;
		private final List<String> errors = new ArrayList<>();

		public ParameterValidator(ParameterTool parameter) {
			this.parameter = parameter;
		}

		public ParameterValidator requireInt(String key) {
			validateInt(key, null, false);
			return this;
		}

		public ParameterValidator requireInt(String key, int minValue, int maxValue) {
			validateInt(key, null, false, minValue, maxValue);
			return this;
		}

		public ParameterValidator optionalInt(String key, String defaultValue) {
			validateInt(key, defaultValue, true);
			return this;
		}

		public ParameterValidator optionalInt(String key, String defaultValue, int minValue, int maxValue) {
			validateInt(key, defaultValue, true, minValue, maxValue);
			return this;
		}

		public ParameterValidator requireLong(String key) {
			validateLong(key, null, false);
			return this;
		}

		public ParameterValidator requireLong(String key, long minValue, long maxValue) {
			validateLong(key, null, false, minValue, maxValue);
			return this;
		}

		public ParameterValidator optionalLong(String key, String defaultValue) {
			validateLong(key, defaultValue, true);
			return this;
		}

		public ParameterValidator optionalLong(String key, String defaultValue, long minValue, long maxValue) {
			validateLong(key, defaultValue, true, minValue, maxValue);
			return this;
		}

		public ParameterValidator requireDouble(String key) {
			validateDouble(key, null, false);
			return this;
		}

		public ParameterValidator requireDouble(String key, double minValue, double maxValue) {
			validateDouble(key, null, false, minValue, maxValue);
			return this;
		}

		public ParameterValidator optionalDouble(String key, String defaultValue) {
			validateDouble(key, defaultValue, true);
			return this;
		}

		public ParameterValidator optionalDouble(String key, String defaultValue, double minValue, double maxValue) {
			validateDouble(key, defaultValue, true, minValue, maxValue);
			return this;
		}

		private void validateInt(String key, String defaultValue, boolean optional) {
			validateInt(key, defaultValue, optional, Integer.MIN_VALUE, Integer.MAX_VALUE);
		}

		private void validateInt(String key, String defaultValue, boolean optional, int minValue, int maxValue) {
			String value = parameter.get(key, defaultValue);
			if (value == null || value.trim().isEmpty()) {
				if (!optional) {
					errors.add(String.format("Parameter '%s' is required but not provided", key));
				}
				return;
			}
			try {
				int intValue = Integer.parseInt(value.trim());
				if (intValue < minValue || intValue > maxValue) {
					errors.add(String.format("Parameter '%s' value '%s' is out of range. Expected value between %d and %d",
							key, value, minValue, maxValue));
				}
			} catch (NumberFormatException e) {
				errors.add(String.format("Parameter '%s' value '%s' is not a valid integer. Expected format: integer%s",
						key, value, defaultValue != null ? " (default: " + defaultValue + ")" : ""));
			}
		}

		private void validateLong(String key, String defaultValue, boolean optional) {
			validateLong(key, defaultValue, optional, Long.MIN_VALUE, Long.MAX_VALUE);
		}

		private void validateLong(String key, String defaultValue, boolean optional, long minValue, long maxValue) {
			String value = parameter.get(key, defaultValue);
			if (value == null || value.trim().isEmpty()) {
				if (!optional) {
					errors.add(String.format("Parameter '%s' is required but not provided", key));
				}
				return;
			}
			try {
				long longValue = Long.parseLong(value.trim());
				if (longValue < minValue || longValue > maxValue) {
					errors.add(String.format("Parameter '%s' value '%s' is out of range. Expected value between %d and %d",
							key, value, minValue, maxValue));
				}
			} catch (NumberFormatException e) {
				errors.add(String.format("Parameter '%s' value '%s' is not a valid long integer. Expected format: long%s",
						key, value, defaultValue != null ? " (default: " + defaultValue + ")" : ""));
			}
		}

		private void validateDouble(String key, String defaultValue, boolean optional) {
			validateDouble(key, defaultValue, optional, -Double.MAX_VALUE, Double.MAX_VALUE);
		}

		private void validateDouble(String key, String defaultValue, boolean optional, double minValue, double maxValue) {
			String value = parameter.get(key, defaultValue);
			if (value == null || value.trim().isEmpty()) {
				if (!optional) {
					errors.add(String.format("Parameter '%s' is required but not provided", key));
				}
				return;
			}
			try {
				double doubleValue = Double.parseDouble(value.trim());
				if (doubleValue < minValue || doubleValue > maxValue) {
					errors.add(String.format("Parameter '%s' value '%s' is out of range. Expected value between %f and %f",
							key, value, minValue, maxValue));
				}
			} catch (NumberFormatException e) {
				errors.add(String.format("Parameter '%s' value '%s' is not a valid double. Expected format: decimal number%s",
						key, value, defaultValue != null ? " (default: " + defaultValue + ")" : ""));
			}
		}

		public void validate() {
			if (!errors.isEmpty()) {
				throw new ParameterValidationException(errors);
			}
		}
	}

	public static ParameterValidator newValidator(ParameterTool parameter) {
		return new ParameterValidator(parameter);
	}

	public static int getInt(ParameterTool parameter, String key, String defaultValue) {
		String value = parameter.get(key, defaultValue);
		try {
			return Integer.parseInt(value.trim());
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(String.format(
					"Parameter '%s' value '%s' is not a valid integer. Expected format: integer (default: %s)",
					key, value, defaultValue), e);
		}
	}

	public static long getLong(ParameterTool parameter, String key, String defaultValue) {
		String value = parameter.get(key, defaultValue);
		try {
			return Long.parseLong(value.trim());
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(String.format(
					"Parameter '%s' value '%s' is not a valid long integer. Expected format: long (default: %s)",
					key, value, defaultValue), e);
		}
	}

	public static double getDouble(ParameterTool parameter, String key, String defaultValue) {
		String value = parameter.get(key, defaultValue);
		try {
			return Double.parseDouble(value.trim());
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(String.format(
					"Parameter '%s' value '%s' is not a valid double. Expected format: decimal number (default: %s)",
					key, value, defaultValue), e);
		}
	}

	public static int getInt(ParameterTool parameter, String key) {
		String value = parameter.get(key);
		if (value == null) {
			throw new IllegalArgumentException(String.format("Required parameter '%s' is not provided", key));
		}
		try {
			return Integer.parseInt(value.trim());
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(String.format(
					"Parameter '%s' value '%s' is not a valid integer. Expected format: integer",
					key, value), e);
		}
	}

	public static long getLong(ParameterTool parameter, String key) {
		String value = parameter.get(key);
		if (value == null) {
			throw new IllegalArgumentException(String.format("Required parameter '%s' is not provided", key));
		}
		try {
			return Long.parseLong(value.trim());
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(String.format(
					"Parameter '%s' value '%s' is not a valid long integer. Expected format: long",
					key, value), e);
		}
	}

	public static double getDouble(ParameterTool parameter, String key) {
		String value = parameter.get(key);
		if (value == null) {
			throw new IllegalArgumentException(String.format("Required parameter '%s' is not provided", key));
		}
		try {
			return Double.parseDouble(value.trim());
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(String.format(
					"Parameter '%s' value '%s' is not a valid double. Expected format: decimal number",
					key, value), e);
		}
	}

	public static int parseInt(String value, String paramName) {
		try {
			return Integer.parseInt(value.trim());
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(String.format(
					"Parameter '%s' value '%s' is not a valid integer. Expected format: integer",
					paramName, value), e);
		}
	}

	public static ParameterTool fromApplicationProperties(Properties properties) {
		Map<String, String> map = new HashMap<>(properties.size());

		properties.forEach((k, v) -> map.put((String) k, (String) v));

		return ParameterTool.fromMap(map);
	}

	public static ParameterTool fromArgsAndApplicationProperties(String[] args) throws IOException {
		ParameterTool parameter = ParameterTool.fromArgs(args);

		Map<String, Properties> applicationProperties = KinesisAnalyticsRuntime.getApplicationProperties();

		Properties flinkProperties = applicationProperties.get("FlinkApplicationProperties");

		if (flinkProperties != null) {
			parameter = parameter.mergeWith(ParameterToolUtils.fromApplicationProperties(flinkProperties));
		}

		return parameter;
	}
}
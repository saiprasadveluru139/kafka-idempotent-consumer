package io.kafka.idempotentconsumer.processing;
import io.kafka.idempotentconsumer.ConsumedRecord;
public class PayloadFieldKeyStrategy implements IdempotencyKeyStrategy {
    private final String fieldName;
    public PayloadFieldKeyStrategy(String fieldName) { this.fieldName = fieldName; }
    @Override public String extractIdempotencyKey(ConsumedRecord consumedRecord) {
        String payload = consumedRecord.recordValue();
        if (payload == null) throw new IllegalArgumentException("Record has no payload to extract field '" + fieldName + "' from");
        // Minimal flat-JSON field extraction, sufficient for simple string/number fields.
        String quoted = "\"" + fieldName + "\"";
        int keyIndex = payload.indexOf(quoted);
        if (keyIndex < 0) throw new IllegalArgumentException("Payload field '" + fieldName + "' not found in record payload");
        int colonIndex = payload.indexOf(':', keyIndex + quoted.length());
        if (colonIndex < 0) throw new IllegalArgumentException("Malformed payload for field '" + fieldName + "'");
        int start = colonIndex + 1;
        while (start < payload.length() && Character.isWhitespace(payload.charAt(start))) start++;
        if (start < payload.length() && payload.charAt(start) == '"') {
            int end = payload.indexOf('"', start + 1);
            if (end < 0) throw new IllegalArgumentException("Unterminated string value for field '" + fieldName + "'");
            return payload.substring(start + 1, end);
        }
        int end = start;
        while (end < payload.length() && (Character.isLetterOrDigit(payload.charAt(end)) || payload.charAt(end)=='-' || payload.charAt(end)=='_' || payload.charAt(end)=='.')) end++;
        if (end == start) throw new IllegalArgumentException("Empty value for field '" + fieldName + "'");
        return payload.substring(start, end);
    }
    @Override public String strategyName() { return "payload-field:" + fieldName; }
    public String fieldName() { return fieldName; }
}

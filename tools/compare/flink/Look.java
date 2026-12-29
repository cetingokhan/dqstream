// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonFactory;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonToken;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.types.Row;

/** Reads the checked fields of a payload once, with their types and the names there are. Flink's
  * own SQL functions for JSON parse the record again for each field and each use of it. */
@FunctionHint(output = @DataTypeHint(
    "ROW<numbers ARRAY<DOUBLE>, texts ARRAY<STRING>, fits ARRAY<INT>, whole INT>"))
public class Look extends TableFunction<Row> {
    private static final JsonFactory FACTORY = new JsonFactory();
    private transient String asked;
    private transient Map<String, Integer> places;
    private transient boolean[] isText;
    private transient Set<String> required;

    /** `fields` has the checked fields, texts with a `*` in front; `names` all that are expected. */
    public void eval(byte[] record, String fields, String names) throws IOException {
        if (!fields.equals(asked)) {
            String[] each = fields.split(",");
            places = new HashMap<>();
            isText = new boolean[each.length];
            for (int at = 0; at < each.length; at++) {
                isText[at] = each[at].startsWith("*");
                places.put(isText[at] ? each[at].substring(1) : each[at], at);
            }
            required = new HashSet<>(Arrays.asList(names.split(",")));
            asked = fields;
        }
        Double[] numbers = new Double[isText.length];
        String[] texts = new String[isText.length];
        Integer[] fits = new Integer[isText.length];
        int whole = 0;
        try (JsonParser parser = FACTORY.createParser(record)) {
            if (parser.nextToken() == JsonToken.START_OBJECT) {
                while (parser.nextToken() == JsonToken.FIELD_NAME) {
                    boolean payload = parser.getCurrentName().equals("payload");
                    if (parser.nextToken() != JsonToken.START_OBJECT || !payload) {
                        parser.skipChildren();
                        continue;
                    }
                    Set<String> found = new HashSet<>();
                    while (parser.nextToken() == JsonToken.FIELD_NAME) {
                        String name = parser.getCurrentName();
                        found.add(name);
                        JsonToken token = parser.nextToken();
                        Integer at = places.get(name);
                        if (at != null && token != JsonToken.VALUE_NULL) {
                            boolean fit = isText[at]
                                ? token == JsonToken.VALUE_STRING : token.isNumeric();
                            fits[at] = fit ? 1 : 0;
                            if (fit && isText[at]) {
                                texts[at] = parser.getText();
                            } else if (fit) {
                                numbers[at] = parser.getDoubleValue();
                            }
                        }
                        parser.skipChildren();
                    }
                    whole = found.equals(required) ? 1 : 0;
                }
            }
        } catch (JsonProcessingException e) {
            return;
        }
        collect(Row.of(numbers, texts, fits, whole));
    }
}

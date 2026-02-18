package enset.ma;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

public class TrafficStatsSerde implements Serde<TrafficStats> {
    private static final ObjectMapper mapper = new ObjectMapper();

    @Override
    public Serializer<TrafficStats> serializer() {
        return (topic, data) -> {
            try {
                return mapper.writeValueAsBytes(data);
            } catch (Exception e) {
                return null;
            }
        };
    }

    @Override
    public Deserializer<TrafficStats> deserializer() {
        return (topic, data) -> {
            try {
                if (data == null) return null;
                return mapper.readValue(data, TrafficStats.class);
            } catch (Exception e) {
                return null;
            }
        };
    }
}
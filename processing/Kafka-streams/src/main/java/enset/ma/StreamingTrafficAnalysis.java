package enset.ma;

import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.*;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;

import java.io.IOException;
import java.util.Properties;
import java.util.Locale;

public class StreamingTrafficAnalysis {

    // Instances statiques pour éviter de les recréer à chaque message
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static final OkHttpClient httpClient = new OkHttpClient();

    public static void main(String[] args) {

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "Analysis-Streaming-Trafic");
        String bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        String statePath = System.getenv().getOrDefault("KAFKA_STREAMS_STATE_DIR", "D:\\kafka-streams-state");
        props.put(StreamsConfig.STATE_DIR_CONFIG, statePath);
        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> sourceStream = builder.stream("traffic-events");

        sourceStream
                .mapValues(value -> {
                    try {
                        return objectMapper.readTree(value);
                    } catch (Exception e) {
                        return null;
                    }
                })
                .filter((key, json) -> json != null)
                .groupBy((key, json) -> json.get("zone").asText(),
                        Grouped.with(Serdes.String(), new JsonSerde()))
                .aggregate(
                        TrafficStats::new,
                        (zone, json, aggregate) -> aggregate.update(json),
                        Materialized.with(Serdes.String(), new TrafficStatsSerde())
                )
                .toStream()
                .foreach(StreamingTrafficAnalysis::sendToInflux);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }

    // LA MÉTHODE MANQUANTE :

    private static void sendToInflux(String zone, TrafficStats stats) {
        String  influxDb = System.getenv().getOrDefault("INFLUXDB_URL","http://influxdb:8086");

        String url = influxDb+"/write?db=smart_city&u=admin&p=admin123";
        long ts = System.currentTimeMillis() * 1000000L;

        // 1. NETTOYAGE DU TAG : On enlève les parenthèses et virgules qui faisaient planter Influx
        String cleanZone = zone.replaceAll("[ ,()]+", "_");

        // 2. FORMATAGE AVEC Locale.US : Force l'utilisation du POINT (.) au lieu de la VIRGULE (,)
        // Le %d pour le flux (entier) et le %d final pour le timestamp
        String line = String.format(Locale.US, "realtime_kpi,zone=%s vitesse=%.2f,occupation=%.2f,flux=%d %d",
                cleanZone,
                stats.avgSpeed,
                stats.avgOccupancy,
                stats.count,
                ts);

        RequestBody body = RequestBody.create(line, MediaType.parse("text/plain"));
        Request request = new Request.Builder()
                .url(url)
                .post(body)
                .build();

        httpClient.newCall(request).enqueue(new Callback() {
            @Override
            public void onFailure(Call call, IOException e) {
                System.err.println("❌ Connexion échouée pour " + cleanZone + ": " + e.getMessage());
            }

            @Override
            public void onResponse(Call call, Response response) throws IOException {
                if (!response.isSuccessful()) {
                    // On affiche la ligne qui a causé l'erreur pour pouvoir débugger
                    System.err.println("⚠️ Rejet InfluxDB [" + response.code() + "] pour " + cleanZone);
                    System.err.println("Ligne envoyée : " + line);
                    System.err.println("Raison : " + response.body().string());
                }
                response.close();
            }
        });
    }
}
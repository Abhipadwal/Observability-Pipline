import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.processor.api.*;
import org.apache.kafka.streams.state.*;

public class Checkout {
    static final ObjectMapper JSON = new ObjectMapper();
    static final String STORE = "payment-history", OUT = "alert-notifications";
    static final String KEY = "checkout-demo/lab";

    static class Rule extends ContextualFixedKeyProcessor<String,String,String> {
        KeyValueStore<String,String> store;
        @Override public void init(FixedKeyProcessorContext<String,String> context) {
            super.init(context);
            store = context.getStateStore(STORE);
        }
        void emit(FixedKeyRecord<String,String> r, JsonNode input, String rule, String transition, String summary) {
            ObjectNode out = JSON.createObjectNode();
            out.put("id",input.get("id").asText()+"-"+rule+"-"+transition)
               .put("source","checkout-demo").put("region","lab").put("severity","P0")
               .put("rule",rule).put("transition",transition).put("summary",summary)
               .put("unix_ns",input.get("unix_ns").asText());
            context().forward(r.withValue(out.toString()));
        }
        @Override public void process(FixedKeyRecord<String,String> r) {
            try {
                JsonNode in=JSON.readTree(r.value());
                String run=in.required("run").asText();
                if (!KEY.equals(r.key()) || !run.matches("[a-zA-Z0-9-]{1,64}") ||
                    !"checkout-demo".equals(in.required("source").asText()) ||
                    !"lab".equals(in.required("region").asText()) ||
                    !in.required("id").asText().startsWith(run+"-") ||
                    in.required("unix_ns").asLong()<=0) throw new IllegalArgumentException("invalid envelope");
                String key = r.key()+"/"+run;
                String saved=store.get(key);
                ObjectNode state=saved==null ? JSON.createObjectNode() : (ObjectNode)JSON.readTree(saved);
                String topic=context().recordMetadata().orElseThrow().topic();
                if ("critical-events".equals(topic)) {
                    if (!"payment_gateway_unavailable".equals(in.required("kind").asText()))
                        throw new IllegalArgumentException("unknown direct event");
                    if (!in.get("id").equals(state.get("direct"))) {
                        emit(r,in,"gateway","firing","Payment gateway unavailable");
                        state.set("direct",in.get("id"));
                    }
                } else {
                    long seq=in.required("sequence").asLong(-1);
                    long last=state.path("last").asLong(-1);
                    int attempts=in.required("attempts").asInt(-1), failures=in.required("failures").asInt(-1);
                    if (seq<0 || failures<0 || failures>attempts) throw new IllegalArgumentException("invalid delta");
                    if (seq<=last) return;
                    ArrayNode window=state.withArray("window");
                    if (seq!=last+1 || in.required("duration_s").asInt()!=10) {
                        window.removeAll();
                        state.put("healthy",0);
                        emit(r,in,"coverage","firing","Missing or incomplete 10-second payment bucket");
                    }
                    state.put("last",seq);
                    if (in.get("duration_s").asInt()==10) {
                        window.addObject().put("n",attempts).put("bad",failures);
                        if (window.size()>6) window.remove(0);
                    }
                    if (window.size()==6) {
                        long n=0,bad=0;
                        for (JsonNode b:window) { n+=b.get("n").asLong(); bad+=b.get("bad").asLong(); }
                        boolean firing=state.path("firing").asBoolean();
                        String summary=bad+" failures in "+n+" payment attempts over six buckets";
                        if (n<100) state.put("healthy",0);
                        else if (bad*100>n*5) {
                            if (!firing) emit(r,in,"failure-rate","firing",summary);
                            state.put("firing",true).put("healthy",0);
                        } else if (firing) {
                            int healthy=state.path("healthy").asInt()+1;
                            state.put("healthy",healthy);
                            if (healthy>=3) {
                                emit(r,in,"failure-rate","resolved",summary);
                                state.put("firing",false).put("healthy",0);
                            }
                        }
                    }
                }
                store.put(key,state.toString());
            } catch (Exception e) {
                // Fail closed so malformed critical input cannot advance silently.
                throw new IllegalStateException("Check payment input before replay",e);
            }
        }
    }
    static Topology topology() {
        StreamsBuilder b=new StreamsBuilder();
        b.addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(STORE),Serdes.String(),Serdes.String()));
        b.stream(List.of("critical-events","critical-inputs"),Consumed.with(Serdes.String(),Serdes.String()))
            .processValues(Rule::new,STORE).to(OUT,Produced.with(Serdes.String(),Serdes.String()));
        return b.build();
    }
    static Properties settings() {
        Properties p=new Properties();
        p.put("application.id","checkout-rules-v1");
        p.put("bootstrap.servers","kafka-critical:9092");
        p.put("processing.guarantee","exactly_once_v2");
        p.put("replication.factor","1");
        p.put("auto.offset.reset","earliest");
        p.put("num.stream.threads","1");
        p.put("state.dir","/tmp/checkout-streams");
        return p;
    }
    public static void main(String[] args) {
        KafkaStreams app=new KafkaStreams(topology(),settings());
        Runtime.getRuntime().addShutdownHook(new Thread(()->app.close()));
        app.start();
    }
}

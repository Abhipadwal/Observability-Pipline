import org.apache.kafka.streams.*;
import org.apache.kafka.common.serialization.*;
import java.nio.file.Files;

public class RuleChecks {
    static void check(boolean pass) { if(!pass) throw new AssertionError(); }
    static String input(int i,int failed) {
        return Checkout.JSON.createObjectNode().put("source","checkout-demo").put("region","lab")
            .put("run","test").put("id","test-"+i).put("sequence",i).put("duration_s",10)
            .put("unix_ns","1700000000000000000").put("attempts",1000).put("failures",failed)
            .put("kind","payment_gateway_unavailable").toString();
    }
    public static void main(String[] args) throws Exception {
        var p=Checkout.settings();
        p.put("state.dir",Files.createTempDirectory("checkout-test").toString());
        try(var driver=new TopologyTestDriver(Checkout.topology(),p)) {
            var counts=driver.createInputTopic("critical-inputs",new StringSerializer(),new StringSerializer());
            var events=driver.createInputTopic("critical-events",new StringSerializer(),new StringSerializer());
            var out=driver.createOutputTopic(Checkout.OUT,new StringDeserializer(),new StringDeserializer());
            var k=Checkout.KEY;
            events.pipeInput(k,input(99,0));
            events.pipeInput(k,input(99,0));
            check(out.readValue().contains("gateway-firing") && out.isEmpty());
            for(int i=0;i<6;i++) counts.pipeInput(k,input(i,50));
            check(out.isEmpty());
            counts.pipeInput(k,input(6,80));
            check(out.readValue().contains("failure-rate-firing"));
            counts.pipeInput(k,input(6,80));
            counts.pipeInput(k,input(7,10));
            counts.pipeInput(k,input(8,10));
            check(out.isEmpty());
            counts.pipeInput(k,input(9,10));
            check(out.readValue().contains("failure-rate-resolved"));
            counts.pipeInput(k,input(11,10));
            check(out.readValue().contains("coverage-firing") && out.isEmpty());
            System.out.println("Kafka Streams topology checks passed");
        }
    }
}

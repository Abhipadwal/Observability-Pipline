import java.io.*;
import java.nio.file.*;
import org.apache.kafka.streams.*;
import org.apache.kafka.common.serialization.*;

// Offline bridge between the real generator, topology and local dispatcher tests.
public class Replay {
    public static void main(String[] args) throws Exception {
        var p=Checkout.settings();
        p.put("state.dir",Files.createTempDirectory("checkout-replay").toString());
        try (var driver=new TopologyTestDriver(Checkout.topology(),p)) {
            var counts=driver.createInputTopic("critical-inputs",new StringSerializer(),new StringSerializer());
            var events=driver.createInputTopic("critical-events",new StringSerializer(),new StringSerializer());
            var out=driver.createOutputTopic(Checkout.OUT,new StringDeserializer(),new StringDeserializer());
            var reader=new BufferedReader(new InputStreamReader(System.in));
            String line;
            while ((line=reader.readLine())!=null) {
                var pair=line.split("\t",2);
                (pair[0].equals("critical-events")?events:counts).pipeInput(Checkout.KEY,pair[1]);
                while(!out.isEmpty()) System.out.println(out.readValue());
            }
        }
    }
}

import io.serengeti.SerengetiBroker;
import java.util.concurrent.CountDownLatch;

/** Run an embedded Serengeti broker (Java SDK) for benchmark/compare.sh. */
public final class EmbeddedBenchServer {
    public static void main(String[] args) throws Exception {
        String host = "127.0.0.1";
        int port = 1883;
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--host") && i + 1 < args.length) {
                host = args[++i];
            } else if (args[i].equals("--port") && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            }
        }
        SerengetiBroker broker = SerengetiBroker.builder().host(host).port(port).start();
        Runtime.getRuntime().addShutdownHook(new Thread(broker::close));
        System.out.println("listening " + broker.address());
        System.out.flush();
        new CountDownLatch(1).await();
    }
}

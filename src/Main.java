import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class Main {
    public static void main(String[] args) {
//        Coordinator coordinator = new Coordinator();
//        coordinator.createMapTask("Path");
//        ExecutorService executor = Executors.newFixedThreadPool(2);
//        Future<?> submit = executor.submit(() -> {
//       });

        Worker worker = new Worker();
        worker.map(List.of("enouth to bound exception, moreeffective"));
    }
}
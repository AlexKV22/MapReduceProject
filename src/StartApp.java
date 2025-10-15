import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class StartApp {
    private final List<CompletableFuture<Void>> futures = Collections.synchronizedList(new ArrayList<>());
    private final int countWorkers;
    private final int countReduce;
    private final List<String> files;
    private final ExecutorService workersExecutor;
    private final ExecutorService coordinatorExecutor;

    public StartApp(int countWorkers, int countReduce, List<String> files) {
        this.countWorkers = countWorkers;
        this.countReduce = countReduce;
        this.files = files;
        this.workersExecutor = Executors.newFixedThreadPool(countWorkers);
        this.coordinatorExecutor = Executors.newSingleThreadExecutor();
    }

    public void start() {
        CompletableFuture<Void> coordinator = createCoordinator(countReduce, files);
        futures.add(coordinator);
        createWorkers(countWorkers);
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        workersExecutor.shutdown();
        coordinatorExecutor.shutdown();
    }


    private void createWorkers(int countWorkers) {
        for (int i = 0; i < countWorkers; i++) {
            CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
                Worker worker = new Worker();
                worker.run();
            }, workersExecutor);
            futures.add(future);
        }
    }

    private CompletableFuture<Void> createCoordinator(int countReduce, List<String> files) {
        return CompletableFuture.runAsync(() -> {
            Coordinator coordinator = new Coordinator(countReduce);
            coordinator.start(files);
        }, coordinatorExecutor);
    }
}

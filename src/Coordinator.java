import java.io.BufferedReader;
import java.io.FileNotFoundException;
import java.io.FileReader;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class Coordinator {
    private final List<String> str = new ArrayList<>();
    private final int workerCount = 4;
    private final ExecutorService executorService = Executors.newFixedThreadPool(workerCount);


    private List<String> getFile(String fileName) {
        try (BufferedReader br = new BufferedReader(new FileReader(fileName)))
        {
            String line;
            while ((line = br.readLine()) != null) {
                str.add(line);
            }
            return str;
        } catch (FileNotFoundException e) {
            throw new RuntimeException("File not found: " + fileName);
        } catch (IOException e) {
            throw new RuntimeException("Error reading file " + fileName, e);
        }
    }
    
    public void createMapTask(String fileName) {
        List<CompletableFuture<List<KeyValue>>> futures = new ArrayList<>();
        getFile(fileName);
        List<List<String>> tasks = cutListTask();
        for (int i = 0; i < workerCount; i++) {
            Worker worker = new Worker();
            List<String> string = tasks.get(i);
            CompletableFuture<List<KeyValue>> objectCompletableFuture = CompletableFuture.supplyAsync(() -> worker.map(string), executorService);
            futures.add(objectCompletableFuture);
        }
        CompletableFuture<Void> voidCompletableFuture = CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
        voidCompletableFuture.join();
        List<List<KeyValue>> results = futures.stream()
                .map(CompletableFuture::join)
                .toList();
    }

    private List<List<String>> cutListTask() {
        List<List<String>> tasks = new ArrayList<>();
        int count = str.size() / workerCount;
        int remainder = str.size() % workerCount;
        int start = 0;
        for (int i = 0; i < workerCount; i++) {
            int end = start + count + (i < remainder ? 1 : 0);
            tasks.add(new ArrayList<>(str.subList(start, end)));
            start = end;
        }
        return tasks;
    }
}

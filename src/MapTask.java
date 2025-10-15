import java.io.Serializable;
import java.util.concurrent.atomic.AtomicInteger;

public class MapTask implements Serializable {
    private static final AtomicInteger taskId =  new AtomicInteger();
    private String filePath;
    private int countReduceTask;

    public MapTask() {
        taskId.incrementAndGet();
    }

    public AtomicInteger getTaskId() {
        return taskId;
    }

    public String getFilePath() {
        return filePath;
    }

    public void setFilePath(String filePath) {
        this.filePath = filePath;
    }

    public int getCountReduceTask() {
        return countReduceTask;
    }

    public void setCountReduceTask(int countReduceTask) {
        this.countReduceTask = countReduceTask;
    }
}

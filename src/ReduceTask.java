import java.io.Serializable;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

public class ReduceTask implements Serializable {
    private static AtomicInteger taskId =  new AtomicInteger();
    private Set<String> tempFile;

    public ReduceTask() {
        taskId.incrementAndGet();
    }

    public static AtomicInteger getTaskId() {
        return taskId;
    }

    public static void setTaskId(AtomicInteger taskId) {
        ReduceTask.taskId = taskId;
    }

    public Set<String> getTempFile() {
        return tempFile;
    }

    public void setTempFile(Set<String> tempFile) {
        this.tempFile = tempFile;
    }
}

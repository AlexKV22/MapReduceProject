import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.FileNotFoundException;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

public class Worker implements Runnable {
    private Socket socket;
    private MapTask mapTask;
    private ReduceTask reduceTask;
    private boolean running = true;
    private ObjectInputStream objectInputStream;
    private ObjectOutputStream objectOutputStream;
    private OutputStream outputStream;
    private InputStream inputStream;
    private Logger logger = Logger.getLogger("Worker");


    private List<KeyValue> map(List<String> str) {
        List<String> list = str.stream().filter(line -> !line.isEmpty()).filter(Objects::nonNull).map(line -> line.split("[\\W_]+")).flatMap(Arrays::stream).toList();
        List<KeyValue> result = new ArrayList<>();
        for (String word : list) {
            result.add(new KeyValue(word, "1"));
        }
        return result;
    }

    private Map<String, Integer> reduce(){
        Map<String, Integer> reduceResult = new HashMap<>();
        Set<String> tempFile = reduceTask.getTempFile();
        if (tempFile.isEmpty()) {
            return reduceResult;
        }
        for (String path : tempFile) {
            if (path == null || path.isEmpty()) {
                logger.log(Level.INFO, "path is null or empty, miss this path");
                continue;
            }
            try (BufferedReader br = new BufferedReader(new FileReader(path))) {
                String line;
                while ((line = br.readLine()) != null) {
                    int index = line.indexOf('\t');
                    String key = line.substring(0, index);
                    reduceResult.computeIfAbsent(key, k -> 0);
                    reduceResult.put(key, reduceResult.get(key) + 1);
                }
            } catch (FileNotFoundException e) {
                logger.warning("File not found: " + path);
            } catch (IOException e) {
                throw new RuntimeException("Error reading file", e);
            }
        }
        return reduceResult;
    }

    private Map<Integer, List<KeyValue>> createBuckets(List<KeyValue> list) {
        Map<Integer, List<KeyValue>> tempFile = new HashMap<>(mapTask.getCountReduceTask());
        for (KeyValue keyValue : list) {
            int numberBucket = (keyValue.getKey().hashCode() & Integer.MAX_VALUE) % mapTask.getCountReduceTask();
            tempFile.computeIfAbsent(numberBucket, k -> new ArrayList<>()).add(keyValue);
        }
        return tempFile;
    }

    private Set<String> createTempFiles(Map<Integer, List<KeyValue>> tempFile) {
        Set<String> tempFiles = new HashSet<>();
        for (Map.Entry<Integer, List<KeyValue>> integerListEntry : tempFile.entrySet()) {
            Integer key = integerListEntry.getKey();
            List<KeyValue> value = integerListEntry.getValue();
            value.sort(Comparator.comparing(KeyValue::getKey));
            String fileName = "mr-" + mapTask.getTaskId() + "-" + key + ".txt";
            try (BufferedWriter writer = new BufferedWriter(new FileWriter(fileName)))
            {
                for (KeyValue keyValue : value) {
                    writer.write(keyValue.getKey() + "\t" + keyValue.getValue());
                    writer.newLine();
                }
            } catch (IOException e) {
                throw new RuntimeException("Could not create temp file", e);
            }
            tempFiles.add(fileName);
        }
        return tempFiles;
    }

    private List<String> getFileTextLines(String fileName) {
        List<String> str = new ArrayList<>();
        try (BufferedReader br = new BufferedReader(new FileReader(fileName)))
        {
            String line;
            while ((line = br.readLine()) != null) {
                str.add(line);
            }
        } catch (FileNotFoundException e) {
            throw new RuntimeException("File not found: " + fileName);
        } catch (IOException e) {
            throw new RuntimeException("Error reading file " + fileName, e);
        }
        return str;
    }

    @Override
    public void run() {
        initWorker();
        while (running) {
            sendMessageForCoordinator(MessageType.READY);
            Object taskFromCoordinator = getTaskFromCoordinator();
            if (taskFromCoordinator != null) {
                Message message = (Message) taskFromCoordinator;
                if (message.getMessageType() == MessageType.MAP) {
                    mapTask = (MapTask) message.getTask();
                    List<String> file = getFileTextLines(mapTask.getFilePath());
                    List<KeyValue> map = map(file);
                    Map<Integer, List<KeyValue>> tempFile = createBuckets(map);
                    Set<String> tempFiles = createTempFiles(tempFile);
                    sendMessageForCoordinator(tempFiles);
                } else if (message.getMessageType() == MessageType.REDUCE) {
                    reduceTask = (ReduceTask) message.getTask();
                    Map<String, Integer> reduce = reduce();
                    sendMessageForCoordinator(reduce);
                } else if (message.getMessageType() == MessageType.STOP) {
                    stopWorker();
                } else if (message.getMessageType() == MessageType.NO_TASK) {
                    continue;
                }
            }
        }
    }

    private void initWorker() {
        try {
            socket = new Socket("localhost", 5050);
            outputStream = socket.getOutputStream();
            inputStream = socket.getInputStream();
            objectOutputStream = new ObjectOutputStream(outputStream);
            objectInputStream = new ObjectInputStream(inputStream);
        } catch (IOException e) {
            throw new RuntimeException("Error initializing socket", e);
        }
    }

    private Object getTaskFromCoordinator() {
        Object task = null;
        try
        {
            task = objectInputStream.readObject();
        } catch (ClassNotFoundException e) {
            throw new RuntimeException("Class not found", e);
        } catch (IOException e) {
            throw new RuntimeException("Error getting answer", e);
        }
        return task;
    }

    private void sendMessageForCoordinator(Object object) {
        try
        {
            objectOutputStream.writeObject(object);
            objectOutputStream.flush();
        } catch (IOException e) {
            throw new RuntimeException("Error send mapResultFiles", e);
        }
    }

    private void stopWorker(){
        running = false;
        try {
            objectOutputStream.close();
            objectInputStream.close();
            outputStream.close();
            inputStream.close();
            socket.close();
        } catch (IOException e) {
            throw new RuntimeException("Error closing socket", e);
        }
    }
}

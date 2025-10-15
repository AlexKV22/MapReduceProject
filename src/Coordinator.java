import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public class Coordinator {
    private final ExecutorService listenerExecutor;

    private final int countReduce;
    private ServerSocket serverSocket;
    private int counterMapTasks;
    private int counterReduceTasks;

    private final ConcurrentLinkedQueue<MapTask> mapTasks = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<ReduceTask> reduceTasks = new ConcurrentLinkedQueue<>();

    private final ConcurrentLinkedQueue<Set<String>> resultMapFiles = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<Map<String, Integer>> resultReduceFiles = new ConcurrentLinkedQueue<>();

    private final AtomicInteger completedMapWorkers = new AtomicInteger(0);
    private final AtomicInteger completedReduceWorkers = new AtomicInteger(0);

    private final Map<Integer, WorkerConnection> connections = new ConcurrentHashMap<>();
    private final AtomicInteger numberConnection = new AtomicInteger(0);

    private volatile boolean reducePhaseStarted = false;
    private volatile boolean stopAsyncCoordinator = true;

    public Coordinator(int countReduce) {
        this.countReduce = countReduce;
        listenerExecutor = Executors.newSingleThreadExecutor();
    }

    public void start(List<String> files) {
        initCoordinator();
        prepareMapTasks(files);
        listen();
    }

    private void initCoordinator() {
        try {
            serverSocket = new ServerSocket(5050);
            serverSocket.setSoTimeout(2000);
        } catch (IOException e) {
            throw new RuntimeException("Could not initialize server socket", e);
        }
    }

    private void prepareMapTasks(List<String> files) {
        for (String path : files) {
            MapTask mapTask = new MapTask();
            mapTask.setFilePath(path);
            mapTask.setCountReduceTask(countReduce);
            mapTasks.add(mapTask);
        }
        counterMapTasks = mapTasks.size();
    }

    private void listen() {
        while (stopAsyncCoordinator) {
            try (ExecutorService workerPool = Executors.newCachedThreadPool())
            {
                Socket socket = serverSocket.accept();
                workerPool.submit(() -> handleWorker(socket));
            } catch (IOException e) {
                createFinalResult();
                stopAsyncCoordinator = false;
                stopCoordinator();
            }
        }
    }

    private void handleWorker(Socket socket) {
        try {
            OutputStream outputStream = socket.getOutputStream();
            InputStream inputStream = socket.getInputStream();
            ObjectOutputStream objectOutputStream = new ObjectOutputStream(outputStream);
            ObjectInputStream objectInputStream = new ObjectInputStream(inputStream);
            WorkerConnection workerConnection = new WorkerConnection(socket, outputStream, inputStream, objectInputStream, objectOutputStream);
            connections.put(numberConnection.incrementAndGet(), workerConnection);
            while (stopAsyncCoordinator) {
                Object request = objectInputStream.readObject();
                synchronized (this) {
                    process(request, objectOutputStream);
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Could not create IO");
        } catch (ClassNotFoundException e) {
            throw new RuntimeException("Could not deserialize class");
        }
    }

    private void process(Object request, ObjectOutputStream objectOutputStream) {
        try {
            if (request == MessageType.READY && !mapTasks.isEmpty()) {
                objectOutputStream.writeObject(new Message(MessageType.MAP, mapTasks.poll()));
                objectOutputStream.flush();
            } else if (request instanceof Set<?>) {
                resultMapFiles.add((Set<String>) request);
                completedMapWorkers.incrementAndGet();
                objectOutputStream.writeObject(new Message(MessageType.OK));
                objectOutputStream.flush();
            } else if (!reducePhaseStarted && mapTasks.isEmpty() && completedMapWorkers.get() == counterMapTasks) {
                reducePhaseStarted = true;
                prepareReduceTasks();
                objectOutputStream.writeObject(new Message(MessageType.OK));
                objectOutputStream.flush();
            } else if (request instanceof Map<?, ?>) {
                resultReduceFiles.add((Map<String, Integer>) request);
                completedReduceWorkers.incrementAndGet();
                objectOutputStream.writeObject(new Message(MessageType.OK));
                objectOutputStream.flush();
            } else if (reducePhaseStarted && !reduceTasks.isEmpty()) {
                objectOutputStream.writeObject(new Message(MessageType.REDUCE, reduceTasks.poll()));
                objectOutputStream.flush();
            } else if (mapTasks.isEmpty() && reduceTasks.isEmpty() && completedReduceWorkers.get() == counterReduceTasks) {
                objectOutputStream.writeObject(new Message(MessageType.STOP));
                objectOutputStream.flush();
            } else {
                objectOutputStream.writeObject(new Message(MessageType.NO_TASK));
                objectOutputStream.flush();
            }
        } catch (IOException e) {
            throw new RuntimeException("Could not process request", e);
        }
    }

    private void prepareReduceTasks() {
        List<Set<String>> reduceList = new ArrayList<>();
        for (int i = 0; i < countReduce; i++) {
            reduceList.add(new HashSet<>());
        }
        for (Set<String> tempFile : resultMapFiles) {
            for (String file : tempFile) {
                String reduceNumber = file.substring(file.lastIndexOf("-") + 1, file.lastIndexOf(".txt"));
                reduceList.get(Integer.parseInt(reduceNumber)).add(file);
            }
        }
        for (Set<String> strings : reduceList) {
            ReduceTask reduceTask = new ReduceTask();
            reduceTask.setTempFile(strings);
            reduceTasks.add(reduceTask);
        }
        counterReduceTasks = reduceTasks.size();
    }

    private void createFinalResult() {
        System.out.println("РЕЗУЛЬТАТ - " + resultReduceFiles);
    }

    private void stopCoordinator() {
        try {
            listenerExecutor.close();
            for (Map.Entry<Integer, WorkerConnection> integerWorkerConnectionEntry : connections.entrySet()) {
                integerWorkerConnectionEntry.getValue().getSocket().close();
                integerWorkerConnectionEntry.getValue().getInputStream().close();
                integerWorkerConnectionEntry.getValue().getOutputStream().close();
                integerWorkerConnectionEntry.getValue().getObjectInputStream().close();
                integerWorkerConnectionEntry.getValue().getObjectOutputStream().close();
            }
            serverSocket.close();
        } catch (IOException e) {
            throw new RuntimeException("Could not close server socket", e);
        }
    }
}

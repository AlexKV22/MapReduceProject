import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class Main {
    public static void main(String[] args) {
        VerifyArgs verifyArgs = new VerifyArgs();
        verifyArgs.verifyArgs(args);
        int countWorkers = Integer.parseInt(args[0]);
        int countReduce = Integer.parseInt(args[1]);
        List<String> files = new ArrayList<>(Arrays.asList(args).subList(2, args.length));
        StartApp startApp = new StartApp(countWorkers, countReduce, files);
        startApp.start();
    }
}
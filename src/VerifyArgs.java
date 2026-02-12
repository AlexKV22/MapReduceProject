import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class VerifyArgs {

    public void verifyArgs(String[] args) {
        if (args.length < 3) {
            throw new IllegalArgumentException("""
                                                Arguments must contain at least min 3 arguments:
                                                args[0] - integer, args[1] - integer,
                                                args[2] and more - file paths
                                                """.stripIndent());
        }
        try
        {
            int countWorkers = Integer.parseInt(args[0]);
            int countReduce = Integer.parseInt(args[1]);
            if (countWorkers < 1 || countReduce < 1) {
                throw new IllegalArgumentException("args[0] and args[1] must be positive integers");
            }
            List<String> files = new ArrayList<>(Arrays.asList(args).subList(2, args.length));
            for (String file : files) {
                if (!Files.exists(Path.of(file))) {
                    throw new IllegalArgumentException("file " + file + " does not exist");
                }
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("args[0] and args[1] are not integers", e);
        }
    }
}

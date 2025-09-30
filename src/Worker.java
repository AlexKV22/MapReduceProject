import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class Worker {

    public List<KeyValue> map (List<String> textLine) {
        List<String> list = textLine.stream().map(line -> line.split("[\\W_]+")).flatMap(Arrays::stream).toList();
        List<KeyValue> result = new ArrayList<>();
        for (String word : list) {
            result.add(new KeyValue(word, "1"));
        }
        return result;
    }
}

import java.io.Serializable;

public class Message implements Serializable {
    private MessageType messageType;
    private Object task;

    public Message(MessageType messageType, Object task) {
        this.messageType = messageType;
        this.task = task;
    }

    public Message(MessageType messageType) {
        this.messageType = messageType;
    }

    public MessageType getMessageType() {
        return messageType;
    }

    public void setMessageType(MessageType messageType) {
        this.messageType = messageType;
    }

    public Object getTask() {
        return task;
    }

    public void setTask(Object task) {
        this.task = task;
    }
}
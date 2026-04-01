package rx.schedulers;

public interface Scheduler {

    void execute(Runnable task);

    void shutdown();
}

package broker.app;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;

public final class Main {
    private static final Logger LOG = System.getLogger(Main.class.getName());

    private Main() {
    }

    public static void main(String[] args) {
        try {
            if (args.length > 0 && args[0].equals(AddUser.COMMAND)) {
                AddUser.run(args);
                return;
            }
            BrokerConfig config = BrokerConfig.load(args);
            Broker broker = Broker.start(config);
            // The port as text, because the logger would format a number as 9,092.
            LOG.log(Level.INFO, "Listening on {0}:{1}", config.listenHost(), String.valueOf(broker.port()));
        } catch (IOException | IllegalArgumentException e) {
            System.err.println("Error: " + e);
            System.exit(1);
        }
    }
}

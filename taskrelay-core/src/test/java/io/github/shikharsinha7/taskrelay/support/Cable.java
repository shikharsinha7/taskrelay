package io.github.shikharsinha7.taskrelay.support;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.util.HashSet;
import java.util.Set;

/**
 * A network between the code under test and PostgreSQL that can go silent the way a real one does: connections stay open,
 * new ones are accepted, and nothing gets through. Once mended, what was held up arrives after all.
 */
public final class Cable implements AutoCloseable {

    private final TestDatabase database;
    private final URI server;
    private final ServerSocket entrance;
    private final Set<Socket> sockets = new HashSet<>(); // guarded by this
    private boolean cut; // guarded by this
    private boolean closed; // guarded by this

    private Cable(TestDatabase database) throws IOException {
        this.database = database;
        this.server = URI.create(database.url().substring("jdbc:".length()));
        this.entrance = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        Thread.ofVirtual().start(this::accept);
    }

    public static Cable to(TestDatabase database) throws IOException {
        return new Cable(database);
    }

    /** The same database at the other end of the cable. A request to cancel a statement gives up after a second. */
    public TestDatabase database() {
        String url = "jdbc:postgresql://" + entrance.getInetAddress().getHostAddress() + ":" + entrance.getLocalPort()
                + server.getPath() + "?cancelSignalTimeout=1";
        return new TestDatabase(url, database.username(), database.password());
    }

    public synchronized void cut() {
        cut = true;
    }

    public synchronized void mend() {
        cut = false;
        notifyAll();
    }

    private synchronized void waitWhileCut() throws InterruptedException {
        while (cut) {
            wait();
        }
    }

    private void accept() {
        while (!entrance.isClosed()) {
            try {
                connect(entrance.accept());
            } catch (IOException e) {
                // close() has ended it, or this one client has hung up already
            }
        }
    }

    private void connect(Socket near) throws IOException {
        Socket far = new Socket(server.getHost(), server.getPort());
        keep(near);
        keep(far);
        Thread.ofVirtual().start(() -> forward(near, far));
        Thread.ofVirtual().start(() -> forward(far, near));
    }

    /** A connection that was accepted just before close() must not outlive it. */
    private synchronized void keep(Socket socket) throws IOException {
        sockets.add(socket);
        if (closed) {
            socket.close();
        } else {
            // As the driver and PostgreSQL do. Without it, small messages wait for each other for up to 40 ms.
            socket.setTcpNoDelay(true);
        }
    }

    private void forward(Socket from, Socket to) {
        byte[] buffer = new byte[8192];
        try (from; to) {
            InputStream in = from.getInputStream();
            OutputStream out = to.getOutputStream();
            for (int length = in.read(buffer); length >= 0; length = in.read(buffer)) {
                waitWhileCut();
                out.write(buffer, 0, length);
            }
            waitWhileCut();
        } catch (IOException | InterruptedException e) {
            // one end has closed, and so the other one closes too
        }
    }

    /** Both ends of every connection notice, and there will be no new ones. What was held up may still arrive. */
    @Override
    public synchronized void close() throws IOException {
        closed = true;
        entrance.close();
        mend();
        for (Socket socket : sockets) {
            socket.close();
        }
    }
}

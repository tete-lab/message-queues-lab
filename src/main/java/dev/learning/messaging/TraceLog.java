package dev.learning.messaging;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import org.springframework.stereotype.Component;

@Component
class TraceLog {
    private static final int LIMIT = 300;
    private final ArrayDeque<Entry> entries = new ArrayDeque<>();
    private long sequence;

    synchronized void add(String broker, String stage, String eventId, String details) {
        if (entries.size() == LIMIT) {
            entries.removeFirst();
        }
        entries.addLast(new Entry(++sequence, Instant.now(), broker, stage, eventId, details));
    }

    synchronized List<Entry> after(long cursor) {
        return entries.stream().filter(entry -> entry.sequence() > cursor).toList();
    }

    record Entry(long sequence, Instant at, String broker, String stage, String eventId, String details) {}
}

package tn.enit.sentinel;

import static org.junit.Assert.assertEquals;
import org.junit.Test;

public class DayExtractorTest {
    @Test public void web() {
        assertEquals("2026-12-03", DayExtractor.day("web_access",
            "192.0.2.1 - - [03/Dec/2026:10:00:00 +0000] \"GET / HTTP/1.1\" 200 12"));
        assertEquals("invalide", DayExtractor.day("web_access", "192.0.2.1 - - [99/Foo/2026:10:00:00 +0000]"));
    }
    @Test public void json() {
        assertEquals("2026-12-03", DayExtractor.day("auth_events",
            "{\"event_id\":\"a\",\"event_time\":\"2026-12-03T10:00:00.120Z\"}"));
        assertEquals("invalide", DayExtractor.day("auth_events", "{\"event_id\":\"a\",\"event_ti"));
    }
    @Test public void csv() {
        assertEquals("2026-12-03", DayExtractor.day("network_flows", "n1,2026-12-03T10:00:00.000Z,x"));
        assertEquals("invalide", DayExtractor.day("network_flows", "n1,hier,x"));
    }
}

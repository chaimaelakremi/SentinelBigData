package tn.enit.sentinel;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Extrait le jour d'un événement brut, sans dépendre du code Spark : c'est un contrôle indépendant. */
public final class DayExtractor {
    public static final String INVALID = "invalide";
    private static final String MONTHS = "JanFebMarAprMayJunJulAugSepOctNovDec";
    private static final Pattern WEB = Pattern.compile("\\[(\\d{2})/([A-Z][a-z]{2})/(\\d{4}):\\d{2}:\\d{2}:\\d{2}");
    private static final Pattern JSON = Pattern.compile("\"event_time\": ?\"(\\d{4}-\\d{2}-\\d{2})T\\d{2}:\\d{2}:\\d{2}");
    private static final Pattern CSV = Pattern.compile("^[^,]*,(\\d{4}-\\d{2}-\\d{2})T\\d{2}:\\d{2}:\\d{2}");

    private DayExtractor() { }

    public static String day(String source, String line) {
        if ("web_access".equals(source)) {
            Matcher m = WEB.matcher(line);
            if (!m.find()) return INVALID;
            int pos = MONTHS.indexOf(m.group(2));
            if (pos < 0 || pos % 3 != 0) return INVALID;
            return String.format("%s-%02d-%s", m.group(3), pos / 3 + 1, m.group(1));
        }
        Matcher m = ("auth_events".equals(source) ? JSON : CSV).matcher(line);
        return m.find() ? m.group(1) : INVALID;
    }
}

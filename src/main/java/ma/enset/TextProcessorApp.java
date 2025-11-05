package ma.enset;

import ma.enset.config.KafkaConfig;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Set;

public class TextProcessorApp {

    private static final Set<String> FORBIDDEN_WORDS = Set.of("HACK", "SPAM", "XXX");
    private static final int MAX_LENGTH = 100;

    public static void main(String[] args) {

        StreamsBuilder builder = new StreamsBuilder();

        // Lire depuis text-input
        KStream<String, String> inputStream = builder.stream("text-input");

        // Nettoyer les messages
        KStream<String, String> cleanedStream = inputStream.mapValues(TextProcessorApp::cleanText);

        // Split en 2 branches
        KStream<String, String>[] branches = cleanedStream.branch(
                (key, value) -> isValid(value),     // Branch 0 : valides
                (key, value) -> true                 // Branch 1 : invalides
        );

        // Envoyer les valides vers text-clean
        branches[0].to("text-clean");

        // Envoyer les invalides vers text-dead-letter
        branches[1].to("text-dead-letter");

        // Démarrer l'application
        KafkaStreams streams = new KafkaStreams(builder.build(), KafkaConfig.getConfig());
        streams.start();

        // Arrêt propre
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

        System.out.println("✅ Text Processor App is running...");
    }

    // Nettoyage du texte
    private static String cleanText(String text) {
        if (text == null) return "";
        return text.trim()
                .replaceAll("\\s+", " ")
                .toUpperCase();
    }

    // Validation du message
    private static boolean isValid(String text) {
        if (text == null || text.isBlank()) return false;
        if (text.length() > MAX_LENGTH) return false;

        for (String forbidden : FORBIDDEN_WORDS) {
            if (text.contains(forbidden)) return false;
        }

        return true;
    }
}
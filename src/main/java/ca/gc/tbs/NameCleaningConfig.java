package ca.gc.tbs;

import ca.gc.tbs.service.BadWords;
import ca.gc.tbs.service.CleanupWords;
import ca.gc.tbs.service.ContentService;
import ca.gc.tbs.service.GlinerNameFinder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Declares the viewer's name-cleaning classes as beans, since they are not components. The cleanup
 * word lists load with this bean. The job fails at startup when GLINER_MODEL_PATH is unset or the
 * GLiNER model does not load.
 */
@Configuration
public class NameCleaningConfig {

  @Bean
  GlinerNameFinder glinerNameFinder(@Value("${GLINER_MODEL_PATH:}") String modelPath) {
    return new GlinerNameFinder(modelPath);
  }

  @Bean
  CleanupWords cleanupWords() {
    return new CleanupWords();
  }

  @Bean
  ContentService contentService(
      BadWords badWords, CleanupWords cleanupWords, GlinerNameFinder glinerNameFinder) {
    return new ContentService(badWords, cleanupWords, glinerNameFinder);
  }
}

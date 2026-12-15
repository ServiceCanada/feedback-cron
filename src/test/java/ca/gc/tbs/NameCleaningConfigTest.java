package ca.gc.tbs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import ca.gc.tbs.service.BadWords;
import ca.gc.tbs.service.CleanupWords;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class NameCleaningConfigTest {

  private final ApplicationContextRunner runner =
      new ApplicationContextRunner()
          .withUserConfiguration(NameCleaningConfig.class)
          .withBean(BadWords.class, () -> mock(BadWords.class))
          .withBean(CleanupWords.class, () -> mock(CleanupWords.class));

  @Test
  void failsStartupWhenTheModelPathIsUnset() {
    runner
        .withPropertyValues("GLINER_MODEL_PATH=")
        .run(
            context ->
                assertThat(context)
                    .hasFailed()
                    .getFailure()
                    .rootCause()
                    .hasMessageContaining("GLINER_MODEL_PATH is not set"));
  }

  @Test
  void failsStartupWhenTheModelDirectoryIsMissing(@TempDir Path tempDir) {
    String missing = tempDir.resolve("missing").toString();

    runner
        .withPropertyValues("GLINER_MODEL_PATH=" + missing)
        .run(
            context ->
                assertThat(context)
                    .hasFailed()
                    .getFailure()
                    .rootCause()
                    .hasMessageContaining(missing));
  }
}

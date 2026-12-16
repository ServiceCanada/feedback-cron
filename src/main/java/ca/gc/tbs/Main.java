package ca.gc.tbs;

import java.net.URI;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.boot.autoconfigure.security.servlet.SecurityAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.context.event.ApplicationEnvironmentPreparedEvent;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;
import org.springframework.core.env.Environment;
import org.springframework.data.mongodb.datatables.DataTablesRepositoryFactoryBean;
import org.springframework.data.mongodb.repository.config.EnableMongoRepositories;

import ca.gc.tbs.service.AirtableSyncService;
import ca.gc.tbs.service.ProblemCleaningService;
import ca.gc.tbs.service.SpreadsheetService;
import ca.gc.tbs.service.TopTaskCleaningService;
import uk.gov.service.notify.NotificationClient;
import uk.gov.service.notify.NotificationClientException;

/**
 * Main entry point for the feedback processing cron job. Orchestrates data cleaning and Airtable
 * synchronization.
 */
@SpringBootApplication(
    exclude = {
      SecurityAutoConfiguration.class,
      DataSourceAutoConfiguration.class,
      HibernateJpaAutoConfiguration.class,
      JpaRepositoriesAutoConfiguration.class
    })
@ComponentScan(
    basePackages = {"ca.gc.tbs.service", "ca.gc.tbs.repository", "ca.gc.tbs.domain"},
    excludeFilters =
        @ComponentScan.Filter(
            type = FilterType.REGEX,
            pattern =
                "ca\\.gc\\.tbs\\.service\\.(DashboardService|EmailService|ErrorKeywordService|ProblemCacheService|ProblemDateService|UserService)"))
@EnableMongoRepositories(
    basePackages = "ca.gc.tbs.repository",
    repositoryFactoryBeanClass = DataTablesRepositoryFactoryBean.class)
public class Main implements CommandLineRunner {
  private static final Logger logger = LoggerFactory.getLogger(Main.class);

  // "mongodb" is the database's host name inside docker-compose.
  static final Set<String> LOCAL_MONGO_HOSTS = Set.of("localhost", "127.0.0.1", "mongodb");

  private final TopTaskCleaningService topTaskCleaningService;
  private final ProblemCleaningService problemCleaningService;
  private final SpreadsheetService spreadsheetService;
  private final AirtableSyncService airtableSyncService;

  // Off for local development: skips Airtable and Google Sheets entirely.
  @Value("${app.integrations.enabled:true}")
  private boolean integrationsEnabled;

  @Autowired
  public Main(
      TopTaskCleaningService topTaskCleaningService,
      ProblemCleaningService problemCleaningService,
      SpreadsheetService spreadsheetService,
      AirtableSyncService airtableSyncService) {
    this.topTaskCleaningService = topTaskCleaningService;
    this.problemCleaningService = problemCleaningService;
    this.spreadsheetService = spreadsheetService;
    this.airtableSyncService = airtableSyncService;
  }

  public static void main(String[] args) {
    if ("true".equalsIgnoreCase(System.getenv("NOTIFY_TEST_MODE"))) {
      sendTestNotification();
      return;
    }

    // Force JDK's built-in XML parser over standalone Xerces, which doesn't support
    // the accessExternalDTD security property that OpenNLP sets on DocumentBuilderFactory.
    System.setProperty(
        "javax.xml.parsers.DocumentBuilderFactory",
        "com.sun.org.apache.xerces.internal.jaxp.DocumentBuilderFactoryImpl");
    new SpringApplicationBuilder(Main.class)
        .web(WebApplicationType.NONE)
        // Runs before any bean is created: some read MongoDB as they start.
        .listeners(
            event -> {
              if (event instanceof ApplicationEnvironmentPreparedEvent prepared) {
                checkLocalMode(prepared.getEnvironment());
              }
            })
        .run(args);
  }

  @Override
  public void run(String... args) throws Exception {
    try {
      runJob();
    } catch (Exception failure) {
      String runId = UUID.randomUUID().toString();
      logger.error("Feedback cron failed (runId={})", runId, failure);
      sendFailureNotification(failure, runId);
      throw failure;
    }
  }

  private void runJob() throws Exception {
    if (integrationsEnabled) {
      airtableSyncService.initialize();
    } else {
      logger.info("Local mode: Airtable and Google Sheets are off");
    }

    logger.info("Cleaning TTS data (personal info + junk removal)");
    topTaskCleaningService.cleanTopTaskSurveys();

    logger.info("Cleaning Problem data (personal info removal)");
    problemCleaningService.cleanProblems();

    if (integrationsEnabled) {
      logger.info("Importing spreadsheets");
      spreadsheetService.importTiers();

      logger.info("Airtable & spreadsheet sync");
      airtableSyncService.syncProblemsToAirtable();
    }

    logger.info("Mark as processed");
    // Local runs never sync to Airtable, so rows can't wait on that to be marked done.
    airtableSyncService.completeProcessing(integrationsEnabled);
  }

  static void checkLocalMode(Environment env) {
    if (!env.getProperty("app.integrations.enabled", Boolean.class, true)) {
      requireLocalMongo(env.getProperty("spring.data.mongodb.uri", "mongodb://localhost:27017"));
    }
  }

  /**
   * Local mode deletes and rewrites records, so it refuses any MongoDB that isn't on this machine
   * or the docker-compose network. Malformed URIs are refused too.
   */
  static void requireLocalMongo(String uri) {
    String host;
    try {
      host = URI.create(uri).getHost();
    } catch (IllegalArgumentException e) {
      host = null;
    }
    if (host == null || !LOCAL_MONGO_HOSTS.contains(host.toLowerCase())) {
      throw new IllegalStateException(
          "Local mode (app.integrations.enabled=false) only runs against MongoDB on "
              + LOCAL_MONGO_HOSTS
              + ", not "
              + host);
    }
  }

  private static void sendFailureNotification(Throwable failure, String runId) {
    String apiKey = System.getenv("NOTIFY_API_KEY");
    String recipient = System.getenv("NOTIFY_FAILURE_EMAIL");
    String templateId = System.getenv("NOTIFY_FAILURE_TEMPLATE_ID");
    if (isBlank(apiKey) || isBlank(recipient) || isBlank(templateId)) {
      logger.error(
          "GC Notify failure alert not sent: set NOTIFY_API_KEY, "
              + "NOTIFY_FAILURE_EMAIL, and NOTIFY_FAILURE_TEMPLATE_ID");
      return;
    }

    Map<String, Object> personalisation =
        notificationPersonalisation(failure.getClass().getSimpleName(), runId);

    try {
      sendNotification(apiKey, recipient, templateId, personalisation, runId);
      logger.info("GC Notify failure alert sent (runId={})", runId);
    } catch (NotificationClientException | RuntimeException notificationFailure) {
      logger.error("Could not send GC Notify failure alert (runId={})", runId, notificationFailure);
    }
  }

  private static void sendTestNotification() {
    String apiKey = System.getenv("NOTIFY_API_KEY");
    String recipient = System.getenv("NOTIFY_FAILURE_EMAIL");
    String templateId = System.getenv("NOTIFY_FAILURE_TEMPLATE_ID");
    if (isBlank(apiKey) || isBlank(recipient) || isBlank(templateId)) {
      throw new IllegalStateException(
          "Notify test requires NOTIFY_API_KEY, "
              + "NOTIFY_FAILURE_EMAIL, and NOTIFY_FAILURE_TEMPLATE_ID");
    }

    String runId = "notify-test-" + UUID.randomUUID();
    try {
      sendNotification(
          apiKey,
          recipient,
          templateId,
          notificationPersonalisation("GC Notify test (no cron processing)", runId),
          runId);
      logger.info("GC Notify test email sent (runId={})", runId);
    } catch (NotificationClientException | RuntimeException notificationFailure) {
      logger.error("GC Notify test email failed (runId={})", runId, notificationFailure);
      throw new IllegalStateException("GC Notify test email failed", notificationFailure);
    }
  }

  private static void sendNotification(
      String apiKey,
      String recipient,
      String templateId,
      Map<String, Object> personalisation,
      String runId)
      throws NotificationClientException {
    new NotificationClient(apiKey).sendEmail(templateId, recipient, personalisation, runId);
  }

  private static Map<String, Object> notificationPersonalisation(String failureType, String runId) {
    return Map.of(
        "job_name",
        "feedback-cj",
        "failure_time",
        Instant.now().toString(),
        "failure_type",
        failureType,
        "run_id",
        runId,
        "logs_location",
        "Kubernetes Job/Pod logs");
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }
}

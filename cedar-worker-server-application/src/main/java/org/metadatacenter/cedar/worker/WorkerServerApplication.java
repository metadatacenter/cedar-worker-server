package org.metadatacenter.cedar.worker;

import org.jspecify.annotations.Nullable;
import io.dropwizard.hibernate.UnitOfWorkAwareProxyFactory;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;
import org.metadatacenter.cedar.util.dw.CedarMicroserviceIndexResource;
import org.metadatacenter.cedar.util.dw.CedarHibernateBundle;
import org.metadatacenter.cedar.util.dw.CedarDependencyHealthCheck;
import org.metadatacenter.cedar.util.dw.CedarMicroserviceApplication;
import org.metadatacenter.cedar.worker.resources.CommandInclusionSubgraphResource;
import org.metadatacenter.cedar.worker.resources.JobsResource;
import org.metadatacenter.config.CedarConfig;
import org.metadatacenter.model.ServerName;
import org.metadatacenter.server.logging.AppLoggerExecutorService;
import org.metadatacenter.server.logging.agg.LogAggregationService;
import org.metadatacenter.server.logging.dao.ApplicationCypherLogDAO;
import org.metadatacenter.server.logging.dao.ApplicationRequestLogDAO;
import org.metadatacenter.server.logging.dao.agg.AggregationRollupDAO;
import org.metadatacenter.server.logging.dao.agg.LogAggregationStateDAO;
import org.metadatacenter.server.logging.dbmodel.ApplicationCypherLog;
import org.metadatacenter.server.logging.dbmodel.ApplicationRequestLog;
import org.metadatacenter.server.logging.dbmodel.ApplicationLogReceipt;
import org.metadatacenter.server.logging.dbmodel.agg.AggCypherHourly;
import org.metadatacenter.server.logging.dbmodel.agg.AggCypherOutlier;
import org.metadatacenter.server.logging.dbmodel.agg.AggCypherQueryCatalog;
import org.metadatacenter.server.logging.dbmodel.agg.AggRequestHourly;
import org.metadatacenter.server.logging.dbmodel.agg.AggRequestOutlier;
import org.metadatacenter.server.logging.dbmodel.agg.AggRequestUserHourly;
import org.metadatacenter.server.logging.dbmodel.agg.LogAggregationState;
import org.metadatacenter.server.queue.util.CloneInstancesQueueService;
import org.metadatacenter.server.queue.util.PermissionQueueService;
import org.metadatacenter.server.resource.CloneInstancesExecutorService;
import org.metadatacenter.server.search.elasticsearch.service.NodeIndexingService;
import org.metadatacenter.server.search.elasticsearch.service.NodeSearchingService;
import org.metadatacenter.server.search.elasticsearch.service.ElasticsearchManagementService;
import org.metadatacenter.server.search.permission.SearchPermissionExecutorService;
import org.metadatacenter.server.search.util.IndexRebuildRegistry;
import org.metadatacenter.server.search.util.IndexUtils;
import org.metadatacenter.server.search.util.RedisIndexRebuildStore;
import org.metadatacenter.worker.AppLoggerQueueProcessor;
import org.metadatacenter.worker.CloneInstancesQueueProcessor;
import org.metadatacenter.worker.HistoricalBackfillJob;
import org.metadatacenter.worker.LiveAggregatorJob;
import org.metadatacenter.worker.LogPruneJob;
import org.metadatacenter.worker.PermissionQueueProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

public class WorkerServerApplication extends CedarMicroserviceApplication<WorkerServerConfiguration> {

  private static final Logger log = LoggerFactory.getLogger(WorkerServerApplication.class);

  // Built in initializeWithBootstrap and initializeApp, which Dropwizard runs before runApp reads them.
  private @Nullable CedarHibernateBundle<WorkerServerConfiguration> hibernate;
  private @Nullable ApplicationRequestLogDAO requestLogDAO;
  private @Nullable ApplicationCypherLogDAO cypherLogDAO;
  private static @Nullable LogAggregationService logAggregationService;
  private static @Nullable PermissionQueueService permissionQueueService;
  private static @Nullable SearchPermissionExecutorService searchPermissionExecutorService;
  private static @Nullable CloneInstancesQueueService cloneInstancesQueueService;
  private static @Nullable CloneInstancesExecutorService cloneInstancesExecutorService;
  private static @Nullable AppLoggerExecutorService appLoggerExecutorService;
  private static @Nullable InclusionSubgraphRegenerationManager inclusionSubgraphRegenerationManager;

  public static void main(String[] args) throws Exception {
    new WorkerServerApplication().run(args);
  }

  @Override
  protected ServerName getServerName() {
    return ServerName.WORKER;
  }

  @Override
  protected void initializeWithBootstrap(Bootstrap<WorkerServerConfiguration> bootstrap, CedarConfig cedarConfig) {
    hibernate = new CedarHibernateBundle<>(
        cedarConfig.getDBLoggingConfig(),
        ApplicationRequestLog.class, new Class[]{
        ApplicationCypherLog.class,
        ApplicationLogReceipt.class,
        AggRequestHourly.class,
        AggCypherHourly.class,
        AggRequestUserHourly.class,
        AggCypherQueryCatalog.class,
        AggRequestOutlier.class,
        AggCypherOutlier.class,
        LogAggregationState.class,
    }
    );
    bootstrap.addBundle(hibernate);
  }

  /** A service an earlier initialization step builds, or a failure naming the step that did not run. */
  private static <T> T built(@Nullable T service, String name, String step) {
    if (service == null) {
      throw new IllegalStateException("The worker's " + name + " is built in " + step + ", which runs first");
    }
    return service;
  }

  @Override
  public void initializeApp() {
    CedarHibernateBundle<WorkerServerConfiguration> hibernate =
        built(this.hibernate, "Hibernate bundle", "initializeWithBootstrap");

    requestLogDAO = new ApplicationRequestLogDAO(hibernate.getSessionFactory());
    cypherLogDAO = new ApplicationCypherLogDAO(hibernate.getSessionFactory());

    // The permission cascade indexes from this process. Without the shared store it would not see a
    // rebuild running in the resource server, and every permission update it applied during one would
    // go only to the index that promotion deletes.
    IndexRebuildRegistry.install(new RedisIndexRebuildStore(cedarConfig.getCacheConfig().getPersistent()));

    permissionQueueService = new PermissionQueueService(cedarConfig.getCacheConfig().getPersistent());

    IndexUtils indexUtils = new IndexUtils(cedarConfig);
    // Ensure additive V1 mappings exist on the serving index before live permission/move writes run,
    // even if the worker starts ahead of the resource server during a rolling deployment.
    try {
      String searchAlias = cedarConfig.getElasticsearchConfig().getIndexes().getSearchIndex().getName();
      indexUtils.ensureIndexAndAliasExist(indexUtils.getEsManagementService(), searchAlias);
    } catch (Exception e) {
      log.warn("Could not ensure search index mappings during worker startup", e);
    }
    NodeSearchingService nodeSearchingService = indexUtils.getNodeSearchingService();
    NodeIndexingService nodeIndexingService = indexUtils.getNodeIndexingService();

    searchPermissionExecutorService = new SearchPermissionExecutorService(cedarConfig, indexUtils,
        nodeSearchingService, nodeIndexingService);

    CloneInstancesExecutorService.injectServices(nodeIndexingService);
    cloneInstancesQueueService = new CloneInstancesQueueService(cedarConfig.getCacheConfig().getPersistent());
    cloneInstancesExecutorService = new CloneInstancesExecutorService(cedarConfig);

    appLoggerExecutorService = new UnitOfWorkAwareProxyFactory(hibernate)
        .create(AppLoggerExecutorService.class,
            new Class[]{ApplicationRequestLogDAO.class, ApplicationCypherLogDAO.class},
            new Object[]{requestLogDAO, cypherLogDAO});

    AggregationRollupDAO aggregationRollupDAO = new AggregationRollupDAO(hibernate.getSessionFactory());
    LogAggregationStateDAO logAggregationStateDAO = new LogAggregationStateDAO(hibernate.getSessionFactory());
    logAggregationService = new UnitOfWorkAwareProxyFactory(hibernate)
        .create(LogAggregationService.class,
            new Class[]{AggregationRollupDAO.class, LogAggregationStateDAO.class},
            new Object[]{aggregationRollupDAO, logAggregationStateDAO});

    inclusionSubgraphRegenerationManager = new InclusionSubgraphRegenerationManager(cedarConfig, userService);
  }

  @Override
  public void runApp(WorkerServerConfiguration configuration, Environment environment) {
    String step = "initializeApp";
    InclusionSubgraphRegenerationManager inclusionSubgraphRegenerationManager = built(
        WorkerServerApplication.inclusionSubgraphRegenerationManager, "inclusion-subgraph job manager", step);
    PermissionQueueService permissionQueueService =
        built(WorkerServerApplication.permissionQueueService, "permission queue", step);
    SearchPermissionExecutorService searchPermissionExecutorService =
        built(WorkerServerApplication.searchPermissionExecutorService, "search permission executor", step);
    CloneInstancesQueueService cloneInstancesQueueService =
        built(WorkerServerApplication.cloneInstancesQueueService, "clone-instances queue", step);
    CloneInstancesExecutorService cloneInstancesExecutorService =
        built(WorkerServerApplication.cloneInstancesExecutorService, "clone-instances executor", step);
    AppLoggerExecutorService appLoggerExecutorService =
        built(WorkerServerApplication.appLoggerExecutorService, "application log executor", step);
    LogAggregationService logAggregationService =
        built(WorkerServerApplication.logAggregationService, "log aggregation service", step);

    final CedarMicroserviceIndexResource index =
        new CedarMicroserviceIndexResource(cedarConfig, getServerName());
    environment.jersey().register(index);

    environment.lifecycle().manage(inclusionSubgraphRegenerationManager);
    final CommandInclusionSubgraphResource commandInclusionsubgraph =
        new CommandInclusionSubgraphResource(cedarConfig, inclusionSubgraphRegenerationManager);
    environment.jersey().register(commandInclusionsubgraph);
    environment.jersey().register(new JobsResource(cedarConfig, inclusionSubgraphRegenerationManager));

    PermissionQueueProcessor searchPermissionProcessor = new PermissionQueueProcessor(permissionQueueService,
        searchPermissionExecutorService);
    environment.lifecycle().manage(searchPermissionProcessor);

    CloneInstancesQueueProcessor cloneInstancesQueueProcessor =
        new CloneInstancesQueueProcessor(cloneInstancesQueueService, cloneInstancesExecutorService);
    environment.lifecycle().manage(new io.dropwizard.lifecycle.Managed() {
      @Override public void start() { cloneInstancesExecutorService.start(); }
      @Override public void stop() { cloneInstancesExecutorService.close(); }
    });
    environment.lifecycle().manage(cloneInstancesQueueProcessor);

    AppLoggerQueueProcessor appLoggerQueueProcessor = new AppLoggerQueueProcessor(appLoggerQueueService,
        appLoggerExecutorService);
    environment.lifecycle().manage(appLoggerQueueProcessor);

    HistoricalBackfillJob historicalBackfillJob = new HistoricalBackfillJob(logAggregationService);
    environment.lifecycle().manage(historicalBackfillJob);

    LiveAggregatorJob liveAggregatorJob = new LiveAggregatorJob(logAggregationService);
    environment.lifecycle().manage(liveAggregatorJob);

    LogPruneJob logPruneJob = new LogPruneJob(logAggregationService);
    environment.lifecycle().manage(logPruneJob);

    // Neo4j is probed for every microservice by the shared bootstrap. The two below are this
    // server's own: it consumes the Redis queues and writes the OpenSearch indexes, so it has
    // nothing left to do when either is gone.
    ElasticsearchManagementService opensearch = new IndexUtils(cedarConfig).getEsManagementService();
    environment.healthChecks().register("redis",
        CedarDependencyHealthCheck.gating("Redis", permissionQueueService::verifyConnectivity));
    environment.healthChecks().register("opensearch",
        CedarDependencyHealthCheck.gating("OpenSearch", opensearch::verifyConnectivity));
    environment.healthChecks().register("queue-consumers", new WorkerQueueConsumersHealthCheck(
        List.of(searchPermissionProcessor, cloneInstancesQueueProcessor, appLoggerQueueProcessor)));
    // Separate from the consumers, and deliberately not gating: a parked message is a backlog to
    // look at, not a server that cannot serve. See WorkerDeadLetterHealthCheck.
    environment.healthChecks().register("queue-dead-letter", new WorkerDeadLetterHealthCheck(
        Map.of(
            "search-permission", permissionQueueService::deadLetterCount,
            "clone-instances", cloneInstancesQueueService::deadLetterCount,
            "app-log", appLoggerQueueService::deadLetterCount)));
  }
}

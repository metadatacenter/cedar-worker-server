package org.metadatacenter.cedar.worker.resources;

import com.codahale.metrics.annotation.Timed;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.metadatacenter.cedar.worker.InclusionSubgraphRegenerationManager;
import org.metadatacenter.cedar.worker.security.AdminCommand;
import org.metadatacenter.config.CedarConfig;
import org.metadatacenter.exception.CedarException;
import org.metadatacenter.rest.context.CedarRequestContext;
import org.metadatacenter.util.http.CedarError;
import org.metadatacenter.util.http.CedarResponse;

import java.net.URI;
import java.util.List;
import java.util.Optional;
import org.metadatacenter.cedar.worker.JobStatus;
import org.metadatacenter.util.http.PagedQuery;
import org.metadatacenter.util.http.PagedListResponse;
import static org.metadatacenter.constant.CedarQueryParameters.QP_KIND;
import static org.metadatacenter.constant.CedarQueryParameters.QP_LIMIT;
import static org.metadatacenter.constant.CedarQueryParameters.QP_OFFSET;

import static org.metadatacenter.constant.CedarPathParameters.PP_ID;

/** The jobs the worker runs, each an inclusion-subgraph regeneration. */
@Path("/jobs")
@Produces(MediaType.APPLICATION_JSON)
@Tag(name = "Jobs")
@SecurityRequirement(name = "api_key")
public class JobsResource extends AbstractWorkerResource {

  private final InclusionSubgraphRegenerationManager jobManager;

  public JobsResource(CedarConfig cedarConfig, InclusionSubgraphRegenerationManager jobManager) {
    super(cedarConfig);
    this.jobManager = jobManager;
  }

  /** Where a caller polls one job, whether it started the job or was refused by it. */
  public static URI jobUri(String jobId) {
    return URI.create("/jobs/" + jobId);
  }

  @GET
  @Timed
  @Operation(summary = "List retained worker jobs", description = "Return inclusion-subgraph jobs newest first. "
      + "The process retains at most 100 jobs and forgets them on restart. Administrators only.")
  @ApiResponses({
      @ApiResponse(responseCode = "200", description = "One page of jobs",
          content = @Content(schema = @Schema(ref = "#/components/schemas/JobPage"))),
      @ApiResponse(responseCode = "400", description = "Invalid kind or paging parameters",
          content = @Content(schema = @Schema(implementation = CedarError.class))),
      @ApiResponse(responseCode = "401", description = "Unauthorized",
          content = @Content(schema = @Schema(implementation = CedarError.class))),
      @ApiResponse(responseCode = "403", description = "Administrators only",
          content = @Content(schema = @Schema(implementation = CedarError.class)))
  })
  public Response listJobs(
      @Parameter(description = "Optional kind: inclusion-subgraph",
          schema = @Schema(allowableValues = {"inclusion-subgraph"}))
      @QueryParam(QP_KIND) Optional<String> kind,
      @Parameter(description = "Page size, 1 to 500; default 100",
          schema = @Schema(minimum = "1", maximum = "500", defaultValue = "100"))
      @QueryParam(QP_LIMIT) Optional<Integer> limit,
      @Parameter(description = "Rows to skip; default 0",
          schema = @Schema(minimum = "0", defaultValue = "0"))
      @QueryParam(QP_OFFSET) Optional<Integer> offset)
      throws CedarException {
    CedarRequestContext c = buildRequestContext();
    AdminCommand.REGENERATE_INCLUSION_SUBGRAPH.enforce(c);
    PagedQuery page = new PagedQuery(100, 500).limit(limit).offset(offset)
        .queryParameters(uriInfo.getQueryParameters());
    page.validate();
    if (kind.isPresent() && !JobStatus.INCLUSION_SUBGRAPH.equals(kind.get())) {
      return CedarResponse.badRequest().message("This server runs only inclusion-subgraph jobs")
          .parameter(QP_KIND, kind.get()).build();
    }
    List<JobStatus> jobs = jobManager.list();
    int start = Math.min(page.getOffset(), jobs.size());
    int end = start + Math.min(page.getLimit(), jobs.size() - start);
    return Response.ok(new JobPage(jobs.subList(start, end), uriInfo.getRequestUri().toString(),
        jobs.size(), page.getLimit(), page.getOffset())).build();
  }

  public static final class JobPage extends PagedListResponse {
    private final List<JobStatus> jobs;
    JobPage(List<JobStatus> jobs, String url, long total, int limit, int offset) {
      this.jobs = jobs;
      page(url, total, limit, offset, false);
    }
    public List<JobStatus> getJobs() { return jobs; }
  }

  @GET
  @Timed
  @Path("/{id}")
  @Operation(summary = "Get the status of one job",
      description = "Report where a regeneration job has got to. Jobs are held in memory, so an "
          + "identifier from before the last restart is no longer known. Restricted to administrators.")
  @ApiResponses({
      @ApiResponse(responseCode = "200", description = "The job and its current state",
          content = @Content(schema = @Schema(ref = "#/components/schemas/JobStatus"))),
      @ApiResponse(responseCode = "401", content = @Content(schema = @Schema(implementation = CedarError.class)), description = "Unauthorized"),
      @ApiResponse(responseCode = "403", content = @Content(schema = @Schema(implementation = CedarError.class)), description = "The caller is not an administrator"),
      @ApiResponse(responseCode = "404", description = "No job answers to this identifier",
          content = @Content(schema = @Schema(implementation = CedarError.class))),
      @ApiResponse(responseCode = "500", content = @Content(schema = @Schema(implementation = CedarError.class)), description = "Internal server error")
  })
  public Response getJob(
      @Parameter(description = "Job identifier, as returned when the job was started.", required = true)
      @PathParam(PP_ID) String id) throws CedarException {
    CedarRequestContext c = buildRequestContext();
    AdminCommand.REGENERATE_INCLUSION_SUBGRAPH.enforce(c);

    return jobManager.find(id)
        .map(job -> Response.ok(job.toStatus()).build())
        .orElseGet(() -> CedarResponse.notFound()
            .message("No job answers to " + id)
            .parameter("jobId", id)
            .build());
  }
}

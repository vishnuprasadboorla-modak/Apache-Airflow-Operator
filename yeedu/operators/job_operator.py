from typing import Optional, Union, Tuple, List
from airflow.exceptions import AirflowException
from yeedu.hooks.yeedu import YeeduHook
from yeedu.utils.cluster_bump_logs import wait_for_bump_pattern
import time
import re


class YeeduJobRunOperator:
    template_fields: Tuple[str] = ("run_id",)

    def __init__(
        self,
        job_id: str,
        base_url: str,
        workspace_id: int,
        tenant_id: str,
        connection_id: str,
        token_variable_name: str,
        restapi_port: int,
        task_cluster_id: int = None,
        arguments: str = None,
        conf: List[str] = None,
        cluster_ids: List[int] = None,
        logger=None,
        *args,
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.job_id: str = job_id
        self.tenant_id: str = tenant_id
        self.base_url: str = base_url
        self.workspace_id: int = workspace_id
        self.connection_id = connection_id
        self.token_variable_name = token_variable_name
        self.restapi_port = restapi_port
        self.task_cluster_id = task_cluster_id
        self.arguments = arguments
        self.conf = conf
        self.cluster_ids = cluster_ids or []
        self._BUMP_PATTERN = re.compile(
            r'exit code:?\s*(?:137|143|139|134|52)|'
            r'oomkilled|outofmemoryerror|java heap space|'
            r'gc overhead limit exceeded|killed process|'
            r'sigkill|sigterm|sigsegv|segmentation fault|sigabrt|'
            r'sparkexitcode|exceed_max_executor_failures|'
            r'driver_timeout|container killed by yarn for exceeding memory limits',
            re.IGNORECASE
        )
        self.hook: YeeduHook = YeeduHook(
            conf_id=self.job_id,
            tenant_id=self.tenant_id,
            base_url=self.base_url,
            workspace_id=self.workspace_id,
            connection_id=self.connection_id,
            token_variable_name=self.token_variable_name,
        )
        self.run_id: Optional[Union[int, None]] = None
        # run currently being waited on; set only while it can still be running so on_kill() knows what to stop
        self._active_run_id: Optional[int] = None
        # Saved for email notifications
        self.attempted_clusters: List[int] = []
        self.last_error_summary: Optional[str] = None
        self.yeedu_run_url: Optional[str] = None
        # Run whose logs the cluster bump check already waited for
        self._logs_waited_run_id: Optional[int] = None
        self.log = logger

    # A failed run that cannot be bumped: wait this long for its logs before reporting them
    FAILED_RUN_LOG_WAIT_SECONDS = 40

    def _should_bump_cluster_from_logs(self, run_id: int) -> bool:
        """
        Inspect logs and workflow errors to decide if this failure qualifies for cluster bump.
        Logs can reach Yeedu minutes after the run ends, so they are read until a pattern shows up or the wait limit passes.

        Args:
            run_id (int): The run ID to check logs for

        Returns:
            bool: True if error patterns indicate cluster bump would help, False otherwise
        """
        def read_texts():
            yield "\n".join(self.hook.get_job_workflow_errors(run_id) or [])
            yield self.hook.get_job_logs(run_id, "stderr", last_n_lines=1000) or ""
            yield self.hook.get_job_logs(run_id, "stdout", last_n_lines=1000) or ""

        self._logs_waited_run_id = run_id
        return wait_for_bump_pattern(read_texts, self._BUMP_PATTERN, run_id, self.log)

    def _failed_run_exception(self, run_id: int, job_status: str) -> AirflowException:
        """Error for a run that ended in a failed status, with its logs; waits for the logs unless the bump check already did."""
        if self._logs_waited_run_id != run_id:
            self.log.info(f"Retrieving logs after {self.FAILED_RUN_LOG_WAIT_SECONDS} seconds sleep for run id: {run_id}")
            time.sleep(self.FAILED_RUN_LOG_WAIT_SECONDS)
        job_log_stdout = self.hook.get_job_logs(run_id, "stdout") or ""
        job_log_stderr = self.hook.get_job_logs(run_id, "stderr") or ""
        job_log = f" stdout: {job_log_stdout} stderr: {job_log_stderr}"
        self.log.info(f"Retrieved logs for run ID: {run_id}, logs: {job_log}")
        # Capture error summary for notifications
        self.last_error_summary = self._build_error_summary(run_id, job_log_stderr)
        return AirflowException(f"Job failed with status '{job_status}', logs: {job_log}")

    def _run_error(self, run_id, job_status) -> AirflowException:
        """Error to raise for the last attempt: with its logs when it ended in a failed status."""
        if run_id is not None and job_status in ["ERROR", "TERMINATED", "STOPPED"]:
            return self._failed_run_exception(run_id, job_status)
        return AirflowException(f"Job failed with status: {job_status}")

    def _build_error_summary(self, run_id: int, stderr: str = None) -> str:
        """Short error summary for email notifications: the last workflow errors, else the last stderr lines."""
        try:
            wf_errors = self.hook.get_job_workflow_errors(run_id) or []
            if wf_errors:
                return "\n".join(wf_errors[-10:])[:1500]
            if stderr:
                return "\n".join(stderr.strip().split('\n')[-20:])[:1500]
            return "No error details available"
        except Exception as e:
            return f"Failed to retrieve error details: {e}"

    def run_job(self, cluster_id=None, context=None, use_master_token_flow=False) -> tuple:
        """
        Runs a job on a specified cluster and handles the complete job lifecycle.

        Args:
            cluster_id (int, optional): The cluster ID to run the job on. 
                                       If None, uses the existing cluster.
            context (dict, optional): Airflow context containing task instance info

        Returns:
            tuple: (success, run_id, job_status, exception)
                  - success (bool): True if job completed successfully, False otherwise
                  - run_id (int): The run ID of the submitted job
                  - job_status (str): Final status of the job
                  - exception (Exception): Exception object if job failed, None otherwise
        """
        run_id = None
        job_status = None
        exception = None

        try:
            # For standalone DAGs: persist working cluster to job record for cross-run memory
            # For pipeline DAGs: cluster promotion handles persistence safely
            if cluster_id is not None and not use_master_token_flow:
                self.log.info(
                    f"Persisting cluster {cluster_id} to job {self.job_id} record for future standalone runs")
                self.hook.update_job_cluster(
                    job_id=self.job_id, cluster_id=int(cluster_id))

            # Extract context values
            task_name = None
            dag_id = None
            dag_run_id = None
            task_instance_id = None
            try_number = None
            map_index = -1
            
            if context:
                ti = context.get('ti')
                if ti:
                    task_name = ti.task_id
                    dag_id = ti.dag_id
                    dag_run_id = ti.run_id
                    task_instance_id = str(ti.id) if ti.id else None  # Convert UUID to string
                    try_number = ti.try_number
                    map_index = ti.map_index
                    self.log.debug(
                        "Pipeline context for submit_job: task_id=%s dag_id=%s run_id=%s try_number=%s map_index=%s",
                        task_name,
                        dag_id,
                        dag_run_id,
                        try_number,
                        map_index,
                    )

            run_id = self.hook.submit_job(
                job_id=self.job_id,
                task_cluster_id=cluster_id if cluster_id is not None else self.task_cluster_id,
                is_background=True,
                arguments=self.arguments,
                conf=self.conf,
                task_name=task_name,
                dag_id=dag_id,
                dag_run_id=dag_run_id,
                task_instance_id=task_instance_id,
                try_number=try_number,
                map_index=map_index
            )

            # Store the run_id for templating and later use
            self.run_id = run_id
            self._active_run_id = run_id

            # Generate job URL for monitoring
            job_run_url = f"{self.base_url}tenant/{self.tenant_id}/workspace/{self.workspace_id}/run/{run_id}/run-metrics?type=spark_job".replace(
                f":{self.restapi_port}/api/v1", ":5173"
            )
            self.yeedu_run_url = job_run_url
            self.log.info(
                f"Job submitted with Run ID: {run_id}. Monitor at: {job_run_url}")

            # Wait for job completion
            self.log.info(
                f"Waiting for job {run_id} to complete")
            job_status = self.hook.wait_for_completion(run_id)
            self._active_run_id = None
            self.log.info(f"Job {run_id} completed with status: {job_status}")

            # Check if job was successful; a failed run's logs are read later, once it is known whether it can be bumped
            if job_status in ["ERROR", "TERMINATED", "STOPPED"]:
                self.log.error(
                    f"Job {run_id} failed with status: {job_status}")
                return False, run_id, job_status, None

            # Success case: logs as they are now, without waiting
            job_log_stdout = self.hook.get_job_logs(run_id, "stdout") or ""
            job_log_stderr = self.hook.get_job_logs(run_id, "stderr") or ""
            self.log.info(
                f"Retrieved logs for run ID: {run_id}, logs:  stdout: {job_log_stdout} stderr: {job_log_stderr}")
            self.log.info(f"Job {run_id} completed successfully")
            return True, run_id, job_status, None

        except Exception as e:
            self.log.error(f"Error executing job: {str(e)}")
            exception = e
            return False, run_id, job_status, exception

        finally:
            self.log.info("Stopping job in finally")

            # If run_id exists, ensure job is killed
            if run_id is not None:
                try:
                    status_response = self.hook.get_job_status(run_id)
                    status = status_response.json().get("run_status")

                    if status in ["RUNNING", "SUBMITTED"]:
                        self.log.info(
                            f"Stopping run id: {run_id}")
                        self.hook.kill_job(run_id)
                except Exception as stop_error:
                    self.log.warning(
                        f"Error during stopping the job run: {str(stop_error)}")

    def stop_run(self) -> None:
        """
        Stop the run that is currently being waited on. Called from YeeduOperator.on_kill() when Airflow
        terminates the task (the finally block in run_job() does not run in that case). Airflow force-kills
        the process a few seconds after on_kill(), so this makes a single attempt and never raises.
        """
        run_id = self._active_run_id
        if run_id is None:
            return
        try:
            self.log.info(f"Task terminated, stopping job run {run_id}")
            self.hook.kill_job(run_id, skip_retry=True)
        except Exception as stop_error:
            self.log.warning(
                f"Error during stopping the job run {run_id}: {stop_error}")

    def execute(self, context: dict) -> None:
        """
        Execute the Yeedu job with cluster bump logic.

        First executes the job on the current cluster. If the job fails and meets cluster bump criteria,
        it will retry on subsequent clusters in the cluster_ids list.
        """
        clusters = self.cluster_ids[:] if self.cluster_ids else []
        user_token_id = None
        use_master_token_flow = False

        try:
            # Check if connection_id is provided for traditional auth flow
            if self.connection_id:
                # Traditional flow: Use connection credentials to login
                self.log.info("Using connection-based authentication flow")
                self.hook.yeedu_login(context)
            else:
                # Pipeline flow: Use master token to create per-task user token
                self.log.info("Using master token authentication flow for pipeline")
                use_master_token_flow = True

                # 1. Extract username, dag_id from context/DAG params
                username, dag_id = self.hook._get_username_dagid_from_context(context)
                if not username:
                    raise AirflowException("Could not identify the user who runs this pipeline.")

                # 2. Get tenant_id from workspace (workspace_id is prefix of dag_id)
                workspace_id = dag_id.split("_")[0] if dag_id else None
                if not workspace_id:
                    raise AirflowException("Could not identify the workspace of this pipeline.")

                workspace_details = self.hook.get_workspace_details(int(workspace_id))
                tenant_id = workspace_details.get('tenant_id')
                if not tenant_id:
                    raise AirflowException("tenant_id not found in workspace details")

                # 3. Create user token using master token
                self.log.info(f"Creating user token for username: {username}, tenant_id: {tenant_id}")
                token_response = self.hook.create_user_token(username, tenant_id)
                user_token_id = token_response.get('token_id')
                user_token = token_response.get('token')

                if not user_token:
                    raise AirflowException("Failed to retrieve user token from response")

                # 4. Update headers with user token
                self.hook.set_headers({'Authorization': f'Bearer {user_token}'})
                self.hook.session.headers.update(self.hook.get_headers())

            # Clusters the workspace can use (None = unknown) and the clusters this task's attempts ran on
            usable_cluster_ids = None
            clusters_tried = []
            if self.cluster_ids:
                self.log.info(
                    f"Cluster bump enabled, planned clusters in order: {self.cluster_ids}"
                )
                usable_cluster_ids = self.hook.get_workspace_cluster_ids(self.workspace_id)

            # First attempt: run using the job's current cluster binding
            self.log.info(
                f"Running job {self.job_id} on the existing cluster configuration"
            )
            success, run_id, job_status, exception = self.run_job(context=context, use_master_token_flow=use_master_token_flow)
            if self.cluster_ids and run_id is not None:
                clusters_tried.append(self.task_cluster_id if self.task_cluster_id is not None else self.hook.get_run_cluster_id(run_id, 'job'))

            # If job succeeded, we're done
            if success:
                self.log.info(
                    f"Job {self.job_id} completed successfully without cluster bump"
                )
                return

            # If job failed, check if we should attempt cluster bump; the logs are read only when a usable fallback is left
            fallback_left = bool(clusters) and self.hook.next_fallback_cluster_index(
                clusters, 0, clusters_tried, usable_cluster_ids) is not None
            if clusters and not fallback_left:
                self.log.info("Cluster bump skipped because no usable fallback cluster is left")
                raise exception or self._run_error(run_id, job_status)

            should_bump = False
            if fallback_left and job_status in ["ERROR", "TERMINATED", "STOPPED"]:
                should_bump = self._should_bump_cluster_from_logs(run_id)

            if not should_bump:
                if clusters:
                    self.log.info(
                        "Cluster bump skipped because failure logs do not match bump criteria"
                    )
                raise exception or self._run_error(run_id, job_status)

            # Start cluster bump process using remaining clusters, if any
            available_clusters = clusters

            if not available_clusters:
                self.log.error(
                    "Cluster bump requested but no additional clusters are configured"
                )
                raise exception or self._run_error(run_id, job_status)

            # Try the next fallback clusters, skipping ones already tried or no longer usable by the workspace
            attempt = 0
            next_index = self.hook.next_fallback_cluster_index(
                available_clusters, 0, clusters_tried, usable_cluster_ids)
            while next_index is not None:
                cluster_id = available_clusters[next_index]
                attempt += 1
                self.log.info(
                    f"Cluster bump attempt {attempt}: switching to cluster {cluster_id} (fallback {next_index + 1} of {len(available_clusters)})"
                )

                # Run job on this cluster
                success, run_id, job_status, exception = self.run_job(
                    cluster_id, context=context, use_master_token_flow=use_master_token_flow)
                clusters_tried.append(cluster_id)

                # If job succeeded, we're done
                if success:
                    self.log.info(
                        f"Job {self.job_id} completed successfully after cluster bump to cluster {cluster_id}"
                    )
                    if use_master_token_flow and context:
                        dag_id_str = context.get('ti') and context['ti'].dag_id
                        parts = dag_id_str.split("_") if dag_id_str else []
                        pipeline_id = int(parts[1]) if len(parts) == 2 else None
                        task_key = context['ti'].task_id if context.get('ti') else None
                        if pipeline_id and task_key:
                            try:
                                self.hook.promote_pipeline_task_cluster(
                                    self.workspace_id, pipeline_id, task_key,
                                    cluster_id, [cid for cid in clusters_tried if cid is not None], usable_cluster_ids)
                            except Exception as promote_err:
                                self.log.warning(
                                    f"Cluster promotion failed (non-fatal, job succeeded): {promote_err}")
                    return

                # No usable fallback left: stop here; otherwise go on only if this failure can be bumped
                next_index = self.hook.next_fallback_cluster_index(
                    available_clusters, next_index + 1, clusters_tried, usable_cluster_ids)
                if next_index is None:
                    break

                should_continue_bump = False
                if job_status in ["ERROR", "TERMINATED", "STOPPED"]:
                    # Only check for cluster bump if we have a terminal failure status
                    should_continue_bump = self._should_bump_cluster_from_logs(
                        run_id
                    )
                if not should_continue_bump:
                    self.log.error(
                        "Cluster bump stopped because the latest failure is not eligible for another bump"
                    )
                    raise exception or self._run_error(run_id, job_status)

                self.log.info(
                    f"Cluster bump will continue, preparing next cluster after failure on cluster {cluster_id}"
                )

            self.log.error(
                "Cluster bump exhausted all configured clusters without success"
            )
            raise exception or self._run_error(run_id, job_status)

        except Exception as e:
            self.log.error(f"Job execution failed: {str(e)}")
            raise

        finally:
            # Cleanup: handle auth cleanup based on flow type
            try:
                if use_master_token_flow and user_token_id:
                    # Pipeline flow: Delete the user token created for this task
                    self.log.info(f"Deleting user token with id: {user_token_id}")
                    self.hook.delete_user_token(user_token_id)
                else:
                    # Traditional flow: Logout if using LDAP or AAD
                    auth_type = self.hook.yeedu_auth_type
                    if auth_type in ["LDAP", "AAD"]:
                        self.hook.yeedu_logout()
            except Exception as e:
                self.log.warning(f"Auth cleanup skipped or failed: {e}")

            # Close HTTP session if it exists
            if hasattr(self, 'hook') and hasattr(self.hook, 'session'):
                try:
                    self.hook.session.close()
                    self.log.info("HTTP session closed in finally block.")
                except Exception as session_close_error:
                    self.log.warning(
                        f"Failed to close HTTP session: {session_close_error}")

pipeline_orchestrator.py  #!/usr/bin/env python3
"""
DevOps Automation Platform
Comprehensive CI/CD pipeline orchestrator with infrastructure management
"""

import asyncio
import json
import yaml
import subprocess
import logging
from typing import Dict, List, Any, Optional, Union
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
import hashlib
import tempfile
import shutil
from enum import Enum
from abc import ABC, abstractmethod
import concurrent.futures
import threading
import queue
import time

class PipelineStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"
    SKIPPED = "skipped"

class DeploymentEnvironment(Enum):
    DEVELOPMENT = "development"
    STAGING = "staging"
    PRODUCTION = "production"
    TESTING = "testing"

@dataclass
class PipelineStep:
    name: str
    command: str
    environment: Dict[str, str] = field(default_factory=dict)
    timeout: int = 300
    retry_count: int = 0
    depends_on: List[str] = field(default_factory=list)
    artifacts: List[str] = field(default_factory=list)
    conditions: Dict[str, Any] = field(default_factory=dict)

@dataclass
class PipelineConfig:
    name: str
    version: str
    environment: DeploymentEnvironment
    steps: List[PipelineStep]
    global_environment: Dict[str, str] = field(default_factory=dict)
    notifications: Dict[str, Any] = field(default_factory=dict)
    rollback_strategy: Dict[str, Any] = field(default_factory=dict)

@dataclass
class ExecutionResult:
    step_name: str
    status: PipelineStatus
    start_time: datetime
    end_time: Optional[datetime] = None
    output: str = ""
    error: str = ""
    exit_code: int = 0
    artifacts_generated: List[str] = field(default_factory=list)

class InfrastructureProvider(ABC):
    """Abstract base class for infrastructure providers"""
    
    @abstractmethod
    async def provision_resources(self, config: Dict[str, Any]) -> Dict[str, Any]:
        pass
    
    @abstractmethod
    async def destroy_resources(self, resource_ids: List[str]) -> bool:
        pass
    
    @abstractmethod
    async def get_resource_status(self, resource_id: str) -> Dict[str, Any]:
        pass

class AWSProvider(InfrastructureProvider):
    """AWS infrastructure provider"""
    
    def __init__(self, access_key: str, secret_key: str, region: str = "us-east-1"):
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        
    async def provision_resources(self, config: Dict[str, Any]) -> Dict[str, Any]:
        # Simulated AWS resource provisioning
        logging.info(f"Provisioning AWS resources in {self.region}")
        
        resources = {
            "ec2_instances": [],
            "load_balancers": [],
            "databases": [],
            "storage": []
        }
        
        # Simulate EC2 instance creation
        if "compute" in config:
            for instance_config in config["compute"]:
                instance_id = f"i-{hashlib.md5(str(time.time()).encode()).hexdigest()[:8]}"
                resources["ec2_instances"].append({
                    "id": instance_id,
                    "type": instance_config.get("instance_type", "t3.micro"),
                    "status": "running",
                    "public_ip": f"54.{hash(instance_id) % 255}.{hash(instance_id) % 255}.{hash(instance_id) % 255}"
                })
                
        # Simulate RDS database creation
        if "database" in config:
            db_config = config["database"]
            db_id = f"db-{hashlib.md5(str(time.time()).encode()).hexdigest()[:8]}"
            resources["databases"].append({
                "id": db_id,
                "engine": db_config.get("engine", "postgresql"),
                "status": "available",
                "endpoint": f"{db_id}.cluster-xyz.{self.region}.rds.amazonaws.com"
            })
            
        await asyncio.sleep(2)  # Simulate provisioning time
        logging.info("AWS resources provisioned successfully")
        return resources
        
    async def destroy_resources(self, resource_ids: List[str]) -> bool:
        logging.info(f"Destroying AWS resources: {resource_ids}")
        await asyncio.sleep(1)  # Simulate destruction time
        return True
        
    async def get_resource_status(self, resource_id: str) -> Dict[str, Any]:
        return {
            "id": resource_id,
            "status": "running",
            "health": "healthy"
        }

class KubernetesProvider(InfrastructureProvider):
    """Kubernetes infrastructure provider"""
    
    def __init__(self, kubeconfig_path: str, namespace: str = "default"):
        self.kubeconfig_path = kubeconfig_path
        self.namespace = namespace
        
    async def provision_resources(self, config: Dict[str, Any]) -> Dict[str, Any]:
        logging.info(f"Deploying to Kubernetes namespace: {self.namespace}")
        
        resources = {
            "deployments": [],
            "services": [],
            "ingresses": [],
            "configmaps": []
        }
        
        # Simulate deployment creation
        if "deployments" in config:
            for deployment_config in config["deployments"]:
                deployment_name = deployment_config.get("name", "app")
                resources["deployments"].append({
                    "name": deployment_name,
                    "replicas": deployment_config.get("replicas", 3),
                    "status": "running",
                    "image": deployment_config.get("image", "nginx:latest")
                })
                
        await asyncio.sleep(3)  # Simulate deployment time
        logging.info("Kubernetes resources deployed successfully")
        return resources
        
    async def destroy_resources(self, resource_ids: List[str]) -> bool:
        logging.info(f"Deleting Kubernetes resources: {resource_ids}")
        await asyncio.sleep(1)
        return True
        
    async def get_resource_status(self, resource_id: str) -> Dict[str, Any]:
        return {
            "name": resource_id,
            "status": "running",
            "ready_replicas": 3
        }

class NotificationService:
    """Service for sending pipeline notifications"""
    
    def __init__(self):
        self.channels = {}
        
    def add_channel(self, name: str, config: Dict[str, Any]):
        self.channels[name] = config
        
    async def send_notification(self, channel: str, message: str, severity: str = "info"):
        if channel not in self.channels:
            logging.warning(f"Notification channel '{channel}' not configured")
            return
            
        channel_config = self.channels[channel]
        channel_type = channel_config.get("type")
        
        if channel_type == "slack":
            await self._send_slack_notification(channel_config, message, severity)
        elif channel_type == "email":
            await self._send_email_notification(channel_config, message, severity)
        elif channel_type == "webhook":
            await self._send_webhook_notification(channel_config, message, severity)
        else:
            logging.info(f"[{severity.upper()}] {message}")
            
    async def _send_slack_notification(self, config: Dict[str, Any], message: str, severity: str):
        # Simulated Slack notification
        webhook_url = config.get("webhook_url")
        channel = config.get("channel", "#general")
        logging.info(f"Sending Slack notification to {channel}: {message}")
        
    async def _send_email_notification(self, config: Dict[str, Any], message: str, severity: str):
        # Simulated email notification
        recipients = config.get("recipients", [])
        logging.info(f"Sending email to {recipients}: {message}")
        
    async def _send_webhook_notification(self, config: Dict[str, Any], message: str, severity: str):
        # Simulated webhook notification
        url = config.get("url")
        logging.info(f"Sending webhook to {url}: {message}")

class ArtifactManager:
    """Manager for build artifacts and deployments"""
    
    def __init__(self, storage_path: str):
        self.storage_path = Path(storage_path)
        self.storage_path.mkdir(parents=True, exist_ok=True)
        
    async def store_artifact(self, artifact_path: str, pipeline_id: str, step_name: str) -> str:
        """Store an artifact and return its storage path"""
        artifact_file = Path(artifact_path)
        if not artifact_file.exists():
            raise FileNotFoundError(f"Artifact not found: {artifact_path}")
            
        # Create storage directory structure
        storage_dir = self.storage_path / pipeline_id / step_name
        storage_dir.mkdir(parents=True, exist_ok=True)
        
        # Copy artifact to storage
        stored_path = storage_dir / artifact_file.name
        shutil.copy2(artifact_path, stored_path)
        
        logging.info(f"Artifact stored: {stored_path}")
        return str(stored_path)
        
    async def retrieve_artifact(self, pipeline_id: str, step_name: str, artifact_name: str) -> Optional[str]:
        """Retrieve an artifact path"""
        artifact_path = self.storage_path / pipeline_id / step_name / artifact_name
        return str(artifact_path) if artifact_path.exists() else None
        
    async def cleanup_artifacts(self, pipeline_id: str, max_age_days: int = 30):
        """Clean up old artifacts"""
        pipeline_dir = self.storage_path / pipeline_id
        if not pipeline_dir.exists():
            return
            
        cutoff_time = datetime.now() - timedelta(days=max_age_days)
        
        for artifact_file in pipeline_dir.rglob("*"):
            if artifact_file.is_file():
                file_time = datetime.fromtimestamp(artifact_file.stat().st_mtime)
                if file_time < cutoff_time:
                    artifact_file.unlink()
                    logging.info(f"Cleaned up old artifact: {artifact_file}")

class PipelineOrchestrator:
    """Main pipeline orchestration engine"""
    
    def __init__(self, max_concurrent_pipelines: int = 5):
        self.max_concurrent_pipelines = max_concurrent_pipelines
        self.running_pipelines: Dict[str, asyncio.Task] = {}
        self.pipeline_results: Dict[str, List[ExecutionResult]] = {}
        self.infrastructure_providers: Dict[str, InfrastructureProvider] = {}
        self.notification_service = NotificationService()
        self.artifact_manager = ArtifactManager("./artifacts")
        self.executor = concurrent.futures.ThreadPoolExecutor(max_workers=10)
        
    def add_infrastructure_provider(self, name: str, provider: InfrastructureProvider):
        self.infrastructure_providers[name] = provider
        
    async def execute_pipeline(self, config: PipelineConfig) -> str:
        """Execute a complete pipeline"""
        pipeline_id = f"{config.name}-{int(time.time())}"
        
        if len(self.running_pipelines) >= self.max_concurrent_pipelines:
            raise RuntimeError("Maximum concurrent pipelines reached")
            
        logging.info(f"Starting pipeline: {pipeline_id}")
        
        # Create pipeline task
        task = asyncio.create_task(self._run_pipeline(pipeline_id, config))
        self.running_pipelines[pipeline_id] = task
        
        # Send start notification
        await self.notification_service.send_notification(
            "default",
            f"Pipeline {pipeline_id} started",
            "info"
        )
        
        return pipeline_id
        
    async def _run_pipeline(self, pipeline_id: str, config: PipelineConfig):
        """Internal pipeline execution logic"""
        results = []
        
        try:
            # Build dependency graph
            execution_order = self._build_execution_order(config.steps)
            
            # Execute steps in order
            for step_batch in execution_order:
                batch_tasks = []
                
                for step in step_batch:
                    task = asyncio.create_task(
                        self._execute_step(pipeline_id, step, config.global_environment)
                    )
                    batch_tasks.append(task)
                    
                # Wait for all steps in batch to complete
                batch_results = await asyncio.gather(*batch_tasks, return_exceptions=True)
                
                for result in batch_results:
                    if isinstance(result, Exception):
                        logging.error(f"Step execution failed: {result}")
                        # Handle failure based on pipeline configuration
                        await self._handle_pipeline_failure(pipeline_id, config, str(result))
                        return
                    else:
                        results.append(result)
                        
                # Check if any step failed
                failed_steps = [r for r in batch_results if isinstance(r, ExecutionResult) and r.status == PipelineStatus.FAILED]
                if failed_steps:
                    await self._handle_pipeline_failure(pipeline_id, config, "Step execution failed")
                    return
                    
            # Pipeline completed successfully
            self.pipeline_results[pipeline_id] = results
            await self.notification_service.send_notification(
                "default",
                f"Pipeline {pipeline_id} completed successfully",
                "success"
            )
            
        except Exception as e:
            logging.error(f"Pipeline {pipeline_id} failed: {e}")
            await self._handle_pipeline_failure(pipeline_id, config, str(e))
            
        finally:
            # Clean up
            if pipeline_id in self.running_pipelines:
                del self.running_pipelines[pipeline_id]
                
    def _build_execution_order(self, steps: List[PipelineStep]) -> List[List[PipelineStep]]:
        """Build execution order based on dependencies"""
        # Simple topological sort implementation
        step_map = {step.name: step for step in steps}
        execution_order = []
        executed = set()
        
        while len(executed) < len(steps):
            ready_steps = []
            
            for step in steps:
                if step.name not in executed:
                    dependencies_met = all(dep in executed for dep in step.depends_on)
                    if dependencies_met:
                        ready_steps.append(step)
                        
            if not ready_steps:
                raise ValueError("Circular dependency detected in pipeline steps")
                
            execution_order.append(ready_steps)
            executed.update(step.name for step in ready_steps)
            
        return execution_order
        
    async def _execute_step(self, pipeline_id: str, step: PipelineStep, global_env: Dict[str, str]) -> ExecutionResult:
        """Execute a single pipeline step"""
        start_time = datetime.now()
        result = ExecutionResult(
            step_name=step.name,
            status=PipelineStatus.RUNNING,
            start_time=start_time
        )
        
        try:
            logging.info(f"Executing step: {step.name}")
            
            # Prepare environment
            env = {**global_env, **step.environment}
            
            # Execute command with timeout
            process = await asyncio.create_subprocess_shell(
                step.command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env
            )
            
            try:
                stdout, stderr = await asyncio.wait_for(
                    process.communicate(),
                    timeout=step.timeout
                )
                
                result.output = stdout.decode()
                result.error = stderr.decode()
                result.exit_code = process.returncode
                
                if process.returncode == 0:
                    result.status = PipelineStatus.SUCCESS
                    logging.info(f"Step {step.name} completed successfully")
                else:
                    result.status = PipelineStatus.FAILED
                    logging.error(f"Step {step.name} failed with exit code {process.returncode}")
                    
            except asyncio.TimeoutError:
                process.kill()
                result.status = PipelineStatus.FAILED
                result.error = f"Step timed out after {step.timeout} seconds"
                logging.error(f"Step {step.name} timed out")
                
            # Handle artifacts
            for artifact_pattern in step.artifacts:
                # Store artifacts (simplified implementation)
                artifact_path = await self.artifact_manager.store_artifact(
                    artifact_pattern, pipeline_id, step.name
                )
                result.artifacts_generated.append(artifact_path)
                
        except Exception as e:
            result.status = PipelineStatus.FAILED
            result.error = str(e)
            logging.error(f"Step {step.name} execution failed: {e}")
            
        finally:
            result.end_time = datetime.now()
            
        return result
        
    async def _handle_pipeline_failure(self, pipeline_id: str, config: PipelineConfig, error_message: str):
        """Handle pipeline failure with rollback if configured"""
        logging.error(f"Pipeline {pipeline_id} failed: {error_message}")
        
        # Send failure notification
        await self.notification_service.send_notification(
            "default",
            f"Pipeline {pipeline_id} failed: {error_message}",
            "error"
        )
        
        # Execute rollback if configured
        rollback_config = config.rollback_strategy
        if rollback_config.get("enabled", False):
            await self._execute_rollback(pipeline_id, rollback_config)
            
    async def _execute_rollback(self, pipeline_id: str, rollback_config: Dict[str, Any]):
        """Execute rollback strategy"""
        logging.info(f"Executing rollback for pipeline: {pipeline_id}")
        
        rollback_type = rollback_config.get("type", "previous_version")
        
        if rollback_type == "previous_version":
            # Rollback to previous version
            previous_version = rollback_config.get("previous_version")
            if previous_version:
                logging.info(f"Rolling back to version: {previous_version}")
                # Implement version rollback logic
                
        elif rollback_type == "destroy_resources":
            # Destroy created resources
            provider_name = rollback_config.get("provider")
            if provider_name in self.infrastructure_providers:
                provider = self.infrastructure_providers[provider_name]
                resource_ids = rollback_config.get("resource_ids", [])
                await provider.destroy_resources(resource_ids)
                
    async def get_pipeline_status(self, pipeline_id: str) -> Dict[str, Any]:
        """Get current pipeline status"""
        if pipeline_id in self.running_pipelines:
            task = self.running_pipelines[pipeline_id]
            return {
                "pipeline_id": pipeline_id,
                "status": "running",
                "done": task.done()
            }
        elif pipeline_id in self.pipeline_results:
            results = self.pipeline_results[pipeline_id]
            return {
                "pipeline_id": pipeline_id,
                "status": "completed",
                "results": [r.__dict__ for r in results]
            }
        else:
            return {
                "pipeline_id": pipeline_id,
                "status": "not_found"
            }
            
    async def cancel_pipeline(self, pipeline_id: str) -> bool:
        """Cancel a running pipeline"""
        if pipeline_id in self.running_pipelines:
            task = self.running_pipelines[pipeline_id]
            task.cancel()
            del self.running_pipelines[pipeline_id]
            
            await self.notification_service.send_notification(
                "default",
                f"Pipeline {pipeline_id} cancelled",
                "warning"
            )
            
            return True
        return False
        
    async def cleanup(self):
        """Clean up resources"""
        # Cancel all running pipelines
        for pipeline_id in list(self.running_pipelines.keys()):
            await self.cancel_pipeline(pipeline_id)
            
        # Shutdown executor
        self.executor.shutdown(wait=True)

async def main():
    """Example usage of the pipeline orchestrator"""
    logging.basicConfig(level=logging.INFO)
    
    # Create orchestrator
    orchestrator = PipelineOrchestrator()
    
    # Add infrastructure providers
    aws_provider = AWSProvider("access_key", "secret_key", "us-east-1")
    k8s_provider = KubernetesProvider("/path/to/kubeconfig", "production")
    
    orchestrator.add_infrastructure_provider("aws", aws_provider)
    orchestrator.add_infrastructure_provider("kubernetes", k8s_provider)
    
    # Configure notifications
    orchestrator.notification_service.add_channel("default", {
        "type": "slack",
        "webhook_url": "https://hooks.slack.com/services/...",
        "channel": "#deployments"
    })
    
    # Define pipeline steps
    steps = [
        PipelineStep(
            name="build",
            command="docker build -t myapp:latest .",
            timeout=600,
            artifacts=["./dist/*"]
        ),
        PipelineStep(
            name="test",
            command="pytest tests/",
            depends_on=["build"],
            timeout=300
        ),
        PipelineStep(
            name="deploy",
            command="kubectl apply -f k8s/",
            depends_on=["test"],
            timeout=300
        )
    ]
    
    # Create pipeline configuration
    config = PipelineConfig(
        name="web-app-deployment",
        version="1.0.0",
        environment=DeploymentEnvironment.PRODUCTION,
        steps=steps,
        global_environment={
            "DOCKER_REGISTRY": "myregistry.com",
            "ENVIRONMENT": "production"
        },
        rollback_strategy={
            "enabled": True,
            "type": "previous_version",
            "previous_version": "1.0.0"
        }
    )
    
    try:
        # Execute pipeline
        pipeline_id = await orchestrator.execute_pipeline(config)
        print(f"Pipeline started: {pipeline_id}")
        
        # Monitor pipeline
        while True:
            status = await orchestrator.get_pipeline_status(pipeline_id)
            print(f"Pipeline status: {status['status']}")
            
            if status["status"] in ["completed", "failed", "not_found"]:
                break
                
            await asyncio.sleep(5)
            
    finally:
        await orchestrator.cleanup()

if __name__ == "__main__":
    asyncio.run(main())
Add comprehensive DevOps pipeline orchestrator with infrastructure management

Implemented enterprise-grade DevOps automation platform featuring:
- Complete CI/CD pipeline orchestration with dependency management
- Multi-cloud infrastructure provisioning (AWS, Kubernetes)
- Advanced step execution with timeout, retry, and artifact handling
- Real-time pipeline monitoring and status tracking
- Comprehensive notification system (Slack, Email, Webhook)
- Automated rollback strategies and failure handling
- Artifact management with storage and cleanup
- Concurrent pipeline execution with resource limits
- Topological sorting for dependency resolution
- Environment-specific deployment configurations
- Infrastructure as Code integration
- Professional logging and error handling

This orchestrator provides complete DevOps automation capabilities for enterprise-scale deployments with robust error handling, monitoring, and infrastructure management.


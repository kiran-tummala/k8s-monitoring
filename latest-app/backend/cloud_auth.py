"""
cloud_auth.py — Cloud-agnostic authentication providers.

Each provider receives a project config dict and returns a Kubernetes ApiClient
(or a CF client for PCF/CF type).  The rest of the app uses these clients
without knowing which cloud it is talking to.

Supported:
  GCP    → Workload Identity (in-cluster) | Service Account key file
  AWS    → IRSA (in-cluster)              | Access keys
  Azure  → Workload Identity (AKS)        | Service Principal | Managed Identity
  PCF    → TKG kubeconfig context         | CF API client credentials
"""

import base64
import logging
import os
import subprocess
import tempfile
from abc import ABC, abstractmethod
from typing import Any

from kubernetes import client as k8s_client, config as k8s_config
from kubernetes.client import Configuration

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# Base
# ─────────────────────────────────────────────────────────────────────────────

class CloudAuthProvider(ABC):
    """Abstract base — all providers implement build_k8s_client()."""

    def __init__(self, project: dict):
        self.project = project

    @abstractmethod
    def build_k8s_client(self) -> k8s_client.ApiClient:
        """Return an authenticated Kubernetes ApiClient."""

    def k8s_clients(self) -> tuple:
        """Convenience: return (CoreV1Api, AppsV1Api, BatchV1Api)."""
        api = self.build_k8s_client()
        return (
            k8s_client.CoreV1Api(api),
            k8s_client.AppsV1Api(api),
            k8s_client.BatchV1Api(api),
        )


# ─────────────────────────────────────────────────────────────────────────────
# GCP
# ─────────────────────────────────────────────────────────────────────────────

class GCPAuthProvider(CloudAuthProvider):
    """
    Supports:
      method: workload_identity  — uses GKE Workload Identity (in-cluster)
      method: service_account_key — uses a GCP SA JSON key file
    """

    def build_k8s_client(self) -> k8s_client.ApiClient:
        cfg  = Configuration()
        auth = self.project.get("auth", {})
        method = auth.get("method", "workload_identity")

        if method == "workload_identity":
            # Try in-cluster first, fall back to local kubeconfig
            try:
                k8s_config.load_incluster_config(client_configuration=cfg)
                logger.info("[GCP] %s: in-cluster Workload Identity", self.project["id"])
            except k8s_config.ConfigException:
                context = auth.get("kubeconfig_context") or self._gke_context()
                k8s_config.load_kube_config(client_configuration=cfg, context=context)
                logger.info("[GCP] %s: kubeconfig context '%s'", self.project["id"], context)

        elif method == "service_account_key":
            import google.auth.transport.requests
            from google.oauth2 import service_account

            key_file = auth.get("key_file") or os.environ.get("GCP_SA_KEY_FILE")
            scopes   = ["https://www.googleapis.com/auth/cloud-platform"]
            creds    = service_account.Credentials.from_service_account_file(key_file, scopes=scopes)
            creds.refresh(google.auth.transport.requests.Request())

            cfg.host      = self._get_cluster_endpoint()
            cfg.api_key   = {"authorization": f"Bearer {creds.token}"}
            cfg.verify_ssl = False
            logger.info("[GCP] %s: service_account_key from %s", self.project["id"], key_file)

        else:
            raise ValueError(f"Unknown GCP auth method: {method}")

        return k8s_client.ApiClient(configuration=cfg)

    def _gke_context(self) -> str:
        proj   = self.project["gcp_project"]
        region = self.project["region"]
        name   = self.project["cluster_name"]
        return f"gke_{proj}_{region}_{name}"

    def _get_cluster_endpoint(self) -> str:
        result = subprocess.run(
            ["gcloud", "container", "clusters", "describe",
             self.project["cluster_name"],
             "--region",  self.project["region"],
             "--project", self.project["gcp_project"],
             "--format=value(endpoint)"],
            capture_output=True, text=True, check=True,
        )
        return f"https://{result.stdout.strip()}"

    def helm_context_flags(self) -> list[str]:
        """Extra flags to pass to the `helm list` subprocess."""
        ctx = self.project.get("auth", {}).get("kubeconfig_context") or self._gke_context()
        return ["--kube-context", ctx]


# ─────────────────────────────────────────────────────────────────────────────
# AWS
# ─────────────────────────────────────────────────────────────────────────────

class AWSAuthProvider(CloudAuthProvider):
    """
    Supports:
      method: irsa         — IAM Role for Service Accounts (recommended, in-cluster)
      method: access_keys  — static AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
    """

    def build_k8s_client(self) -> k8s_client.ApiClient:
        import boto3

        cfg    = Configuration()
        auth   = self.project.get("auth", {})
        method = auth.get("method", "irsa")

        # Build a boto3 session
        session = self._make_boto_session(auth, method)

        # Get EKS cluster details
        eks  = session.client("eks", region_name=self.project["region"])
        info = eks.describe_cluster(name=self.project["cluster_name"])["cluster"]

        endpoint = info["endpoint"]
        ca_data  = info["certificateAuthority"]["data"]
        token    = self._get_bearer_token(session)

        # Write the CA cert to a temp file (kubernetes client needs a file path)
        with tempfile.NamedTemporaryFile(suffix=".crt", delete=False) as f:
            f.write(base64.b64decode(ca_data))
            ca_path = f.name

        cfg.host                    = endpoint
        cfg.api_key                 = {"authorization": f"Bearer {token}"}
        cfg.ssl_ca_cert             = ca_path
        cfg.verify_ssl              = True
        logger.info("[AWS] %s: authenticated via %s", self.project["id"], method)

        return k8s_client.ApiClient(configuration=cfg)

    def _make_boto_session(self, auth: dict, method: str):
        import boto3

        if method == "irsa":
            # Inside EKS, IRSA automatically sets AWS_WEB_IDENTITY_TOKEN_FILE
            # and AWS_ROLE_ARN env vars — boto3 picks these up automatically.
            return boto3.Session(region_name=self.project["region"])

        elif method == "access_keys":
            key_id  = auth.get("aws_access_key_id")  or os.environ.get("AWS_ACCESS_KEY_ID")
            secret  = auth.get("aws_secret_access_key") or os.environ.get("AWS_SECRET_ACCESS_KEY")
            return boto3.Session(
                aws_access_key_id=key_id,
                aws_secret_access_key=secret,
                region_name=self.project["region"],
            )

        elif method == "assume_role":
            import boto3
            sts    = boto3.client("sts")
            assumed = sts.assume_role(
                RoleArn=auth["role_arn"],
                RoleSessionName="k8s-dashboard",
            )
            creds = assumed["Credentials"]
            return boto3.Session(
                aws_access_key_id=creds["AccessKeyId"],
                aws_secret_access_key=creds["SecretAccessKey"],
                aws_session_token=creds["SessionToken"],
                region_name=self.project["region"],
            )

        raise ValueError(f"Unknown AWS auth method: {method}")

    def _get_bearer_token(self, session) -> str:
        """Generate an EKS bearer token (equivalent to aws eks get-token)."""
        from botocore.auth import SigV4Auth
        from botocore.awsrequest import AWSRequest
        from botocore.credentials import Credentials
        import urllib.parse, datetime

        cluster     = self.project["cluster_name"]
        region      = self.project["region"]
        credentials = session.get_credentials().get_frozen_credentials()

        # Pre-signed STS GetCallerIdentity URL with the x-k8s-aws-id header
        url = (
            f"https://sts.{region}.amazonaws.com/"
            f"?Action=GetCallerIdentity&Version=2011-06-15"
        )
        request = AWSRequest(
            method="GET",
            url=url,
            headers={"x-k8s-aws-id": cluster},
        )
        SigV4Auth(credentials, "sts", region).add_auth(request)
        presigned = request.prepare().url

        token = "k8s-aws-v1." + base64.urlsafe_b64encode(
            presigned.encode()
        ).rstrip(b"=").decode()
        return token

    def helm_context_flags(self) -> list[str]:
        """For helm, set the kubeconfig context."""
        region  = self.project["region"]
        name    = self.project["cluster_name"]
        account = self.project.get("aws_account_id", "")
        ctx     = f"arn:aws:eks:{region}:{account}:cluster/{name}"
        return ["--kube-context", ctx]


# ─────────────────────────────────────────────────────────────────────────────
# Azure
# ─────────────────────────────────────────────────────────────────────────────

class AzureAuthProvider(CloudAuthProvider):
    """
    Supports:
      method: workload_identity   — AKS Workload Identity (in-cluster, federated
                                    credentials — recommended)
      method: managed_identity    — system/user-assigned managed identity
      method: service_principal   — client ID + secret (dev/CI fallback)
      method: kubeconfig_context  — explicit kubeconfig context (local dev)
    """

    def build_k8s_client(self) -> k8s_client.ApiClient:
        cfg    = Configuration()
        auth   = self.project.get("auth", {})
        method = auth.get("method", "workload_identity")

        if method == "kubeconfig_context":
            k8s_config.load_kube_config(
                client_configuration=cfg,
                context=auth["kubeconfig_context"],
            )
            logger.info("[Azure] %s: kubeconfig context '%s'",
                        self.project["id"], auth["kubeconfig_context"])
            return k8s_client.ApiClient(configuration=cfg)

        # All other methods use azure-identity to get a token, then talk to
        # the AKS cluster endpoint directly.
        from azure.identity import (
            DefaultAzureCredential,
            ClientSecretCredential,
            ManagedIdentityCredential,
            WorkloadIdentityCredential,
        )
        from azure.mgmt.containerservice import ContainerServiceClient

        subscription_id = self.project["azure_subscription_id"]
        resource_group  = self.project["resource_group"]
        cluster_name    = self.project["cluster_name"]
        tenant_id       = self.project.get("azure_tenant_id", "")

        # ── Build the credential object based on auth method ─────────────────
        if method == "workload_identity":
            # AKS Workload Identity — uses AZURE_CLIENT_ID, AZURE_TENANT_ID,
            # AZURE_FEDERATED_TOKEN_FILE, AZURE_AUTHORITY_HOST env vars that
            # the mutating webhook injects automatically into the pod.
            credential = WorkloadIdentityCredential()
            logger.info("[Azure] %s: AKS Workload Identity", self.project["id"])

        elif method == "managed_identity":
            client_id = auth.get("managed_identity_client_id")
            credential = (ManagedIdentityCredential(client_id=client_id)
                          if client_id else ManagedIdentityCredential())
            logger.info("[Azure] %s: Managed Identity", self.project["id"])

        elif method == "service_principal":
            client_id     = auth["azure_client_id"]
            secret_env    = auth.get("azure_client_secret_env", "AZURE_CLIENT_SECRET")
            client_secret = os.environ.get(secret_env, "")
            credential = ClientSecretCredential(
                tenant_id=tenant_id,
                client_id=client_id,
                client_secret=client_secret,
            )
            logger.info("[Azure] %s: Service Principal", self.project["id"])

        else:
            credential = DefaultAzureCredential()
            logger.info("[Azure] %s: DefaultAzureCredential fallback", self.project["id"])

        # ── Fetch AKS cluster endpoint + CA cert via ARM ──────────────────────
        aks_client = ContainerServiceClient(credential, subscription_id)
        creds      = aks_client.managed_clusters.list_cluster_user_credentials(
            resource_group_name=resource_group,
            resource_name=cluster_name,
        )
        # kubeconfigs is a list of {name, value} — first entry is the user kubeconfig
        kubeconfig_bytes = creds.kubeconfigs[0].value
        kubeconfig_yaml  = base64.b64decode(kubeconfig_bytes).decode("utf-8")

        # Parse the kubeconfig and build a Configuration
        import yaml as _yaml
        kc = _yaml.safe_load(kubeconfig_yaml)

        ctx_name     = kc["current-context"]
        ctx          = next(c for c in kc["contexts"] if c["name"] == ctx_name)["context"]
        cluster_spec = next(c for c in kc["clusters"] if c["name"] == ctx["cluster"])["cluster"]

        cfg.host = cluster_spec["server"]

        # Write CA cert to temp file
        with tempfile.NamedTemporaryFile(suffix=".crt", delete=False) as f:
            f.write(base64.b64decode(cluster_spec["certificate-authority-data"]))
            cfg.ssl_ca_cert = f.name

        # Use the Azure AD token directly as the bearer token (AAD-integrated AKS).
        # For kubelogin-based clusters this works because AAD tokens are
        # accepted by the API server via the OIDC-authentication flow.
        token_obj = credential.get_token("6dae42f8-4368-4678-94ff-3960e28e3630/.default")
        cfg.api_key    = {"authorization": f"Bearer {token_obj.token}"}
        cfg.verify_ssl = True

        return k8s_client.ApiClient(configuration=cfg)

    def helm_context_flags(self) -> list[str]:
        """
        Point helm at the right cluster via kubeconfig context.
        The AKS convention is "<cluster-name>" or "<cluster-name>-admin".
        """
        ctx = (self.project.get("auth", {}).get("kubeconfig_context")
               or self.project.get("cluster_name", ""))
        return ["--kube-context", ctx]




class PCFAuthProvider(CloudAuthProvider):
    """
    PCF has two sub-types:
      pcf_type: tkg  — Tanzu Kubernetes Grid; full K8s, uses kubeconfig from UAA
      pcf_type: cf   — Cloud Foundry; returns a CFClient instead of K8s ApiClient
    """

    def build_k8s_client(self) -> k8s_client.ApiClient:
        pcf_type = self.project.get("pcf_type", "tkg")

        if pcf_type == "tkg":
            return self._build_tkg_client()
        elif pcf_type == "cf":
            # CF type doesn't use the K8s API — raise so main.py knows to use CF endpoints
            raise PCFCloudFoundryMode(self.project)
        else:
            raise ValueError(f"Unknown pcf_type: {pcf_type}")

    def _build_tkg_client(self) -> k8s_client.ApiClient:
        auth    = self.project.get("auth", {})
        method  = auth.get("method", "uaa_kubeconfig")
        cfg     = Configuration()

        if method == "uaa_kubeconfig":
            context = auth.get("kubeconfig_context", self.project.get("cluster_name"))
            k8s_config.load_kube_config(client_configuration=cfg, context=context)
            logger.info("[PCF/TKG] %s: kubeconfig context '%s'", self.project["id"], context)

        elif method == "tkgi":
            # Run `tkgi get-kubeconfig <cluster>` and load the resulting config
            cluster = self.project["cluster_name"]
            api_url = self.project.get("tkgi_api_url", "")
            subprocess.run(
                ["tkgi", "get-kubeconfig", cluster,
                 "-a", api_url, "--insecure-skip-tls-verify"],
                check=True, capture_output=True,
            )
            k8s_config.load_kube_config(client_configuration=cfg, context=cluster)
            logger.info("[PCF/TKG] %s: tkgi kubeconfig loaded", self.project["id"])

        return k8s_client.ApiClient(configuration=cfg)

    def helm_context_flags(self) -> list[str]:
        ctx = self.project.get("auth", {}).get("kubeconfig_context") or self.project.get("cluster_name", "")
        return ["--kube-context", ctx]

    def build_cf_client(self):
        """Return a CloudFoundry client for pcf_type: cf projects."""
        from cloudfoundry_client.client import CloudFoundryClient

        auth      = self.project.get("auth", {})
        method    = auth.get("method", "cf_client_credentials")
        endpoint  = self.project["cf_api_endpoint"]

        cf = CloudFoundryClient(endpoint, verify=True)

        if method == "cf_client_credentials":
            client_id     = auth["cf_client_id"]
            secret_env    = auth.get("cf_client_secret_env", "CF_CLIENT_SECRET")
            client_secret = os.environ.get(secret_env, "")
            cf.init_with_client_credentials(client_id, client_secret)

        elif method == "cf_user_password":
            user     = auth.get("cf_username") or os.environ.get("CF_USERNAME", "")
            password = os.environ.get("CF_PASSWORD", "")
            cf.init_with_user_credentials(user, password)

        logger.info("[PCF/CF] %s: CF client initialized (%s)", self.project["id"], method)
        return cf


class PCFCloudFoundryMode(Exception):
    """Raised when a PCF project uses CF API instead of Kubernetes."""
    def __init__(self, project: dict):
        self.project = project
        super().__init__(f"Project {project['id']} uses Cloud Foundry mode")


# ─────────────────────────────────────────────────────────────────────────────
# Factory
# ─────────────────────────────────────────────────────────────────────────────

PROVIDERS: dict[str, type[CloudAuthProvider]] = {
    "gcp":   GCPAuthProvider,
    "aws":   AWSAuthProvider,
    "azure": AzureAuthProvider,
    "pcf":   PCFAuthProvider,
}


def get_provider(project: dict) -> CloudAuthProvider:
    """Return the correct CloudAuthProvider for a project config dict."""
    cloud = project.get("cloud", "gcp").lower()
    cls   = PROVIDERS.get(cloud)
    if not cls:
        raise ValueError(f"Unsupported cloud '{cloud}'. Supported: {list(PROVIDERS.keys())}")
    return cls(project)

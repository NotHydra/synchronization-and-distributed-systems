import datetime
import ipaddress
import os
import ssl
from pathlib import Path
from typing import Optional

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID


class TLSManager:
    """
    Manages TLS certificates for inter-node communication.
    Generates a self-signed CA and per-node certificates signed by that CA.
    """

    def __init__(self, certs_dir: str = "./certs"):
        self.certs_dir = Path(certs_dir)
        self.certs_dir.mkdir(parents=True, exist_ok=True)
        self._ca_key: Optional[rsa.RSAPrivateKey] = None
        self._ca_cert: Optional[x509.Certificate] = None

    def setup_ca(self) -> tuple:
        """Generate or load the CA key and certificate."""
        ca_key_path = self.certs_dir / "ca.key"
        ca_cert_path = self.certs_dir / "ca.crt"

        if ca_key_path.exists() and ca_cert_path.exists():
            with open(ca_key_path, "rb") as f:
                self._ca_key = serialization.load_pem_private_key(f.read(), password=None)
            with open(ca_cert_path, "rb") as f:
                self._ca_cert = x509.load_pem_x509_certificate(f.read())
            return self._ca_key, self._ca_cert

        # Generate new CA
        self._ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        subject = issuer = x509.Name([
            x509.NameAttribute(NameOID.COUNTRY_NAME, "ID"),
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, "DistributedSyncSystem"),
            x509.NameAttribute(NameOID.COMMON_NAME, "DSS-CA"),
        ])

        self._ca_cert = (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(issuer)
            .public_key(self._ca_key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(datetime.datetime.utcnow())
            .not_valid_after(datetime.datetime.utcnow() + datetime.timedelta(days=3650))
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .sign(self._ca_key, hashes.SHA256())
        )

        with open(ca_key_path, "wb") as f:
            f.write(self._ca_key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption(),
            ))
        with open(ca_cert_path, "wb") as f:
            f.write(self._ca_cert.public_bytes(serialization.Encoding.PEM))

        return self._ca_key, self._ca_cert

    def generate_node_cert(self, node_id: str, node_host: str = "localhost") -> tuple:
        """Generate a key and certificate for a specific node, signed by the CA."""
        if not self._ca_key or not self._ca_cert:
            self.setup_ca()

        key_path = self.certs_dir / f"{node_id}.key"
        cert_path = self.certs_dir / f"{node_id}.crt"

        if key_path.exists() and cert_path.exists():
            with open(key_path, "rb") as f:
                key = serialization.load_pem_private_key(f.read(), password=None)
            with open(cert_path, "rb") as f:
                cert = x509.load_pem_x509_certificate(f.read())
            return key, cert

        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        subject = x509.Name([
            x509.NameAttribute(NameOID.COUNTRY_NAME, "ID"),
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, "DistributedSyncSystem"),
            x509.NameAttribute(NameOID.COMMON_NAME, node_id),
        ])

        # SAN: support both hostname and IP
        san_entries = [x509.DNSName(node_host), x509.DNSName("localhost")]
        try:
            san_entries.append(x509.IPAddress(ipaddress.ip_address(node_host)))
        except ValueError:
            pass
        san_entries.append(x509.IPAddress(ipaddress.ip_address("127.0.0.1")))

        cert = (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(self._ca_cert.subject)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(datetime.datetime.utcnow())
            .not_valid_after(datetime.datetime.utcnow() + datetime.timedelta(days=365))
            .add_extension(x509.SubjectAlternativeName(san_entries), critical=False)
            .sign(self._ca_key, hashes.SHA256())
        )

        with open(key_path, "wb") as f:
            f.write(key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption(),
            ))
        with open(cert_path, "wb") as f:
            f.write(cert.public_bytes(serialization.Encoding.PEM))

        return key, cert

    def get_server_ssl_context(self, node_id: str) -> ssl.SSLContext:
        """Create SSL context for the node's aiohttp server."""
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(
            certfile=str(self.certs_dir / f"{node_id}.crt"),
            keyfile=str(self.certs_dir / f"{node_id}.key"),
        )
        ctx.load_verify_locations(cafile=str(self.certs_dir / "ca.crt"))
        ctx.verify_mode = ssl.CERT_REQUIRED
        return ctx

    def get_client_ssl_context(self, node_id: str) -> ssl.SSLContext:
        """Create SSL context for outgoing connections from this node."""
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.load_cert_chain(
            certfile=str(self.certs_dir / f"{node_id}.crt"),
            keyfile=str(self.certs_dir / f"{node_id}.key"),
        )
        ctx.load_verify_locations(cafile=str(self.certs_dir / "ca.crt"))
        ctx.check_hostname = False
        return ctx

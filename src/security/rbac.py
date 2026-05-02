import time
from enum import Enum
from typing import Dict, Optional, Set

import jwt


class Role(Enum):
    ADMIN = "admin"
    LOCK_CLIENT = "lock_client"
    PRODUCER = "producer"
    CONSUMER = "consumer"
    CACHE_CLIENT = "cache_client"
    NODE = "node"           # internal node-to-node communication


class Permission(Enum):
    LOCK_ACQUIRE = "lock:acquire"
    LOCK_RELEASE = "lock:release"
    LOCK_READ = "lock:read"
    QUEUE_PUBLISH = "queue:publish"
    QUEUE_CONSUME = "queue:consume"
    QUEUE_ACK = "queue:ack"
    CACHE_READ = "cache:read"
    CACHE_WRITE = "cache:write"
    CACHE_DELETE = "cache:delete"
    ADMIN_ALL = "admin:all"
    NODE_INTERNAL = "node:internal"


ROLE_PERMISSIONS: Dict[Role, Set[Permission]] = {
    Role.ADMIN: set(Permission),  # all permissions
    Role.LOCK_CLIENT: {Permission.LOCK_ACQUIRE, Permission.LOCK_RELEASE, Permission.LOCK_READ},
    Role.PRODUCER: {Permission.QUEUE_PUBLISH},
    Role.CONSUMER: {Permission.QUEUE_CONSUME, Permission.QUEUE_ACK},
    Role.CACHE_CLIENT: {Permission.CACHE_READ, Permission.CACHE_WRITE, Permission.CACHE_DELETE},
    Role.NODE: {Permission.NODE_INTERNAL, Permission.LOCK_ACQUIRE, Permission.LOCK_RELEASE,
                Permission.QUEUE_PUBLISH, Permission.QUEUE_CONSUME, Permission.CACHE_READ,
                Permission.CACHE_WRITE},
}


class RBACManager:
    """Role-Based Access Control with JWT token support."""

    def __init__(self, secret: str, expiry_seconds: int = 3600):
        self._secret = secret
        self._expiry = expiry_seconds
        self._revoked_tokens: Set[str] = set()

    def issue_token(self, user_id: str, role: Role) -> str:
        """Issue a signed JWT token for a user with a given role."""
        now = time.time()
        payload = {
            "sub": user_id,
            "role": role.value,
            "iat": now,
            "exp": now + self._expiry,
            "jti": f"{user_id}-{int(now)}",
        }
        return jwt.encode(payload, self._secret, algorithm="HS256")

    def verify_token(self, token: str) -> Optional[Dict]:
        """Verify a JWT token. Returns decoded payload or None if invalid."""
        try:
            if token in self._revoked_tokens:
                return None
            payload = jwt.decode(token, self._secret, algorithms=["HS256"])
            return payload
        except jwt.ExpiredSignatureError:
            return None
        except jwt.InvalidTokenError:
            return None

    def revoke_token(self, token: str):
        self._revoked_tokens.add(token)

    def has_permission(self, token: str, permission: Permission) -> bool:
        """Check if the token holder has a specific permission."""
        payload = self.verify_token(token)
        if not payload:
            return False
        try:
            role = Role(payload.get("role", ""))
        except ValueError:
            return False
        return permission in ROLE_PERMISSIONS.get(role, set())

    def get_role(self, token: str) -> Optional[Role]:
        payload = self.verify_token(token)
        if not payload:
            return None
        try:
            return Role(payload.get("role", ""))
        except ValueError:
            return None

    def get_user_id(self, token: str) -> Optional[str]:
        payload = self.verify_token(token)
        return payload.get("sub") if payload else None

    def extract_token_from_header(self, auth_header: str) -> Optional[str]:
        """Parse 'Bearer <token>' header."""
        if not auth_header or not auth_header.startswith("Bearer "):
            return None
        return auth_header[7:].strip()

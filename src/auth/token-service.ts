import jwt from 'jsonwebtoken';

export interface TokenClaims {
  userId: string;
  /** Expiry, epoch milliseconds. */
  expiresAt: number;
}

export class AuthError extends Error {}

/**
 * Issues and verifies short-lived JWTs. In a real system tokens come from an identity
 * provider (Cognito, Auth0, Keycloak...); the server would only verify them.
 */
export class TokenService {
  constructor(
    private readonly secret: string,
    private readonly ttlSeconds: number,
  ) {}

  issue(userId: string, ttlSeconds = this.ttlSeconds): { token: string; expiresAt: number } {
    const token = jwt.sign({}, this.secret, {
      subject: userId,
      expiresIn: ttlSeconds,
      algorithm: 'HS256',
    });
    return { token, expiresAt: Date.now() + ttlSeconds * 1000 };
  }

  verify(token: string): TokenClaims {
    try {
      const payload = jwt.verify(token, this.secret, { algorithms: ['HS256'] });
      if (typeof payload === 'string' || !payload.sub || !payload.exp) throw new Error('malformed');
      return { userId: payload.sub, expiresAt: payload.exp * 1000 };
    } catch {
      throw new AuthError('Invalid or expired token');
    }
  }
}

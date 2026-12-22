import { useState, type ReactNode } from 'react';
import { Navigate, Outlet, useLocation } from 'react-router';
import { useAuth } from '../../context/AuthContext';

export interface ProtectedRouteProps {
  children?: ReactNode;
}

export function ProtectedRoute({ children }: ProtectedRouteProps) {
  const { session, isAuthenticated } = useAuth();
  const location = useLocation();
  const authenticated = Boolean(session && isAuthenticated);
  const [hadSession] = useState(authenticated);

  if (!authenticated) {
    // When an active session clears (logout/expireSession), AuthContext or TopNav already dispatches
    // the exact /login?reason=... transition; returning null avoids clobbering query params via <Navigate>.
    if (hadSession) {
      return null;
    }
    return <Navigate to="/login" state={{ from: location }} replace />;
  }

  return children ? <>{children}</> : <Outlet />;
}

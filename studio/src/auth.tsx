import { createContext, useContext } from 'react';
import type { User } from './api';

export interface AuthState {
  user: User;
  logout: () => void;
}

export const AuthCtx = createContext<AuthState | null>(null);

export function useAuth(): AuthState {
  const a = useContext(AuthCtx);
  if (!a) throw new Error('useAuth outside a session');
  return a;
}

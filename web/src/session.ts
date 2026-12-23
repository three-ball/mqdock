import { MutationCache, QueryCache, QueryClient, useQuery } from "@tanstack/react-query";
import { api, ApiError, type User } from "./api";

const me = ["me"] as const;

// A 401 from any call means the session ended: show the sign-in screen.
const signedOutOn401 = (error: Error) => {
  if (error instanceof ApiError && error.status === 401) queryClient.setQueryData(me, null);
};

export const queryClient: QueryClient = new QueryClient({
  queryCache: new QueryCache({ onError: signedOutOn401 }),
  mutationCache: new MutationCache({ onError: signedOutOn401 }),
  defaultOptions: { queries: { retry: false } },
});

/** The signed-in user, or null when nobody is. */
export const useMe = () =>
  useQuery({
    queryKey: me,
    queryFn: async () => {
      try {
        return await api<User>("GET", "/api/auth/me");
      } catch (error) {
        if (error instanceof ApiError && error.status === 401) return null;
        throw error;
      }
    },
  });

export const signIn = async (username: string, password: string) =>
  queryClient.setQueryData(me, await api<User>("POST", "/api/auth/login", { username, password }));

export const signOut = async () => {
  try {
    await api("POST", "/api/auth/logout");
  } catch (error) {
    if (!(error instanceof ApiError && error.status === 401)) throw error;
  }
  // Nothing of this user may show to the next one.
  queryClient.removeQueries({ predicate: (q) => q.queryKey[0] !== me[0] });
  queryClient.setQueryData(me, null);
};

import { createContext, useContext } from "react";
import type { S } from "./api";
export const UserContext = createContext<S["User"] | null>(null);
export function useUser() {
  const user = useContext(UserContext)!;
  return {
    ...user,
    admin: user.role === "ADMIN",
    edit: user.role !== "OPERATOR",
    drain: user.role !== "DEVELOPER",
  };
}

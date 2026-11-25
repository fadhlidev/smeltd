/**
 * The accounts the e2e backend is made with (compose.e2e.yaml): throwaway
 * test users in a throwaway container.
 */

/** Admin user; every test but the sign-in ones runs as them. */
export const ADMIN = "e2e";

/** A viewer: may look, not change. */
export const VIEWER = "looker";

/** Both accounts' password (compose.e2e.yaml `E2E_PASSWORD`). */
export const PASSWORD = "e2e-password";

/** Where the admin's signed-in browser state is kept between the setup and the tests. */
export const ADMIN_STATE = "e2e/.auth/admin.json";

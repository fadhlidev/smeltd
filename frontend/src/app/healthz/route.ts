/** Liveness for the container HEALTHCHECK and load balancers. It never calls the backend. */
export function GET() {
  return Response.json({ status: "ok" });
}

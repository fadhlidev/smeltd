import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, http } from "msw";
import { describe, expect, it } from "vitest";

import { SidebarProvider } from "@/components/ui/sidebar";
import { API, server, startMswServer } from "@/test/msw";
import { renderWithQuery } from "@/test/query";

import { NotificationsPage } from "./notifications-page";

startMswServer();

/** Renders the page inside the sidebar context its header needs. */
function renderPage() {
  return renderWithQuery(
    <SidebarProvider>
      <NotificationsPage />
    </SidebarProvider>,
  );
}

/** A listed Slack notification named `name`. */
function row(name: string, extra: object = {}) {
  return {
    name,
    ok: true,
    notification: { channel: { type: "webhook", url: "${secret:SLACK}", format: "slack" } },
    last: {},
    ...extra,
  };
}

describe("NotificationsPage", () => {
  it("lists notifications with where they go and their last send", async () => {
    server.use(
      http.get(`${API}/notifications`, () =>
        HttpResponse.json({
          notifications: [
            row("ops", { last: { ok: false, event: "failed", sent_at: "2026-11-24T19:00:00Z", error: "HTTP 500" } }),
            row("mail", {
              notification: {
                on: ["succeeded", "failed"],
                enabled: false,
                channel: { type: "email", server: { host: "h" }, from: "f", to: ["a@x"] },
              },
              last: { ok: true, event: "succeeded" },
            }),
            { name: "broken", ok: false, last: {} },
          ],
        }),
      ),
    );
    renderPage();
    const ops = (await screen.findByText("ops")).closest("tr")!;
    expect(within(ops).getByText("Slack webhook")).toBeInTheDocument();
    expect(within(ops).getByText("failed")).toBeInTheDocument();
    expect(within(ops).getByText("Failed (failed) · 24 Nov 2026, 19:00 UTC")).toHaveAttribute("title", "HTTP 500");
    const mail = screen.getByText("mail").closest("tr")!;
    expect(within(mail).getByText("Off")).toBeInTheDocument();
    expect(within(mail).getByText("Email to a@x")).toBeInTheDocument();
    expect(within(mail).getByText("succeeded, failed")).toBeInTheDocument();
    expect(within(mail).getByText("Sent (succeeded)")).toBeInTheDocument();
    const broken = screen.getByText("broken").closest("tr")!;
    expect(within(broken).getByText("Problems")).toBeInTheDocument();
    expect(within(broken).getByText("Not sent yet")).toBeInTheDocument();
    expect(within(broken).getByRole("button", { name: "Edit broken" })).toBeDisabled();
  });

  it("says when there is nothing, or when the list fails", async () => {
    server.use(http.get(`${API}/notifications`, () => HttpResponse.json({ notifications: [] })));
    const { unmount } = renderPage();
    expect(await screen.findByText("No notifications")).toBeInTheDocument();
    unmount();
    server.use(http.get(`${API}/notifications`, () => HttpResponse.json({ error: { message: "no project" } }, { status: 500 })));
    renderPage();
    expect(await screen.findByRole("alert")).toHaveTextContent("no project");
  });

  it("creates an email notification with options under Advanced", { timeout: 15_000 }, async () => {
    let saved: unknown;
    let created = false;
    server.use(
      http.get(`${API}/notifications`, () => HttpResponse.json({ notifications: created ? [row("mail")] : [] })),
      http.put(`${API}/notifications/mail`, async ({ request }) => {
        expect(request.headers.get("If-None-Match")).toBe("*");
        saved = await request.json();
        created = true;
        return HttpResponse.json({ name: "mail", etag: '"1"' }, { status: 201 });
      }),
    );
    const user = userEvent.setup();
    renderPage();
    await user.click(await screen.findByRole("button", { name: "New notification" }));
    const dialog = screen.getByRole("dialog", { name: "New notification" });
    expect(within(dialog).queryByLabelText("Headers")).toBeNull();
    await user.type(within(dialog).getByLabelText("Name"), "mail");
    await user.selectOptions(within(dialog).getByLabelText("Send"), "email");
    await user.type(within(dialog).getByLabelText("SMTP server"), "smtp.example.com");
    await user.type(within(dialog).getByLabelText("From"), "smeltd@example.com");
    await user.type(within(dialog).getByLabelText("To"), "ops@example.com");
    await user.click(within(dialog).getByLabelText("Succeeded"));
    await user.click(within(dialog).getByRole("button", { name: "Advanced" }));
    await user.selectOptions(within(dialog).getByLabelText("Security"), "tls");
    await user.type(within(dialog).getByLabelText("User"), "me");
    await user.type(within(dialog).getByLabelText("Password"), "hunter2");
    await user.click(within(dialog).getByRole("button", { name: "Save" }));
    expect(within(dialog).getByRole("alert")).toHaveTextContent("${secret:NAME}");
    await user.clear(within(dialog).getByLabelText("Password"));
    await user.type(within(dialog).getByLabelText("Password"), "${{secret:SMTP_PW}");
    await user.type(within(dialog).getByLabelText("Only these schedules"), "nightly");
    await user.click(within(dialog).getByRole("button", { name: "Save" }));

    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(saved).toEqual({
      on: ["succeeded", "failed"],
      schedules: ["nightly"],
      channel: {
        type: "email",
        server: { host: "smtp.example.com", security: "tls", user: "me", password: "${secret:SMTP_PW}" },
        from: "smeltd@example.com",
        to: ["ops@example.com"],
      },
    });
    expect(await screen.findByText("mail")).toBeInTheDocument();
  });

  it("sends tests and shows what came back, without saving", { timeout: 15_000 }, async () => {
    const tests: unknown[] = [];
    server.use(
      http.get(`${API}/notifications`, () => HttpResponse.json({ notifications: [] })),
      http.post(`${API}/notifications/test`, async ({ request }) => {
        tests.push(await request.json());
        if (tests.length === 1) return HttpResponse.json({ ok: true });
        if (tests.length === 2) return HttpResponse.json({ ok: false, error: "The webhook answered HTTP 500." });
        if (tests.length === 3) return HttpResponse.json({ ok: false });
        return HttpResponse.json({ error: { message: "bad notification" } }, { status: 422 });
      }),
    );
    const user = userEvent.setup();
    renderPage();
    await user.click(await screen.findByRole("button", { name: "New notification" }));
    const dialog = screen.getByRole("dialog");
    await user.type(within(dialog).getByLabelText("URL"), "https://hooks.example.com/x");
    await user.selectOptions(within(dialog).getByLabelText("Format"), "teams");
    await user.click(within(dialog).getByRole("button", { name: "Advanced" }));
    await user.type(within(dialog).getByLabelText("Headers"), "Authorization: Key ${{secret:K}");
    const send = within(dialog).getByRole("button", { name: "Send test" });
    await user.click(send);
    expect(await within(dialog).findByRole("status")).toHaveTextContent("Test sent.");
    expect(tests[0]).toEqual({
      name: null,
      event: "failed",
      notification: {
        channel: { type: "webhook", url: "https://hooks.example.com/x", format: "teams", headers: { Authorization: "Key ${secret:K}" } },
      },
    });
    await user.click(send);
    expect(await within(dialog).findByText("The webhook answered HTTP 500.")).toBeInTheDocument();
    await user.click(send);
    expect(await within(dialog).findByText("It couldn't be sent.")).toBeInTheDocument();
    await user.click(send);
    expect(await within(dialog).findByText("bad notification")).toBeInTheDocument();
    await user.type(within(dialog).getByLabelText("Body"), "[[1]");
    await user.click(send);
    expect(within(dialog).getByRole("alert")).toHaveTextContent("JSON object");
    expect(tests).toHaveLength(4);
  });

  it("edits a saved notification at the revision it read, and deletes", { timeout: 15_000 }, async () => {
    let saved: [string | null, unknown] | null = null;
    let deleted = false;
    const slack = row("ops").notification;
    server.use(
      http.get(`${API}/notifications`, () => HttpResponse.json({ notifications: deleted ? [] : [row("ops")] })),
      http.get(`${API}/notifications/ops`, () => HttpResponse.json({ ...row("ops"), etag: '"7"', problems: [] })),
      http.put(`${API}/notifications/ops`, async ({ request }) => {
        saved = [request.headers.get("If-Match"), await request.json()];
        return HttpResponse.json({ error: { message: "changed since you read it" } }, { status: 412 });
      }),
      http.delete(`${API}/notifications/ops`, () => {
        deleted = true;
        return new HttpResponse(null, { status: 204 });
      }),
    );
    const user = userEvent.setup();
    renderPage();
    await user.click(await screen.findByRole("button", { name: "Edit ops" }));
    const dialog = await screen.findByRole("dialog", { name: "Notification ops" });
    expect(within(dialog).getByLabelText("Name")).toBeDisabled();
    expect(within(dialog).getByLabelText("URL")).toHaveValue("${secret:SLACK}");
    await user.click(within(dialog).getByLabelText("Enabled"));
    await user.click(within(dialog).getByRole("button", { name: "Save" }));
    expect(await within(dialog).findByText("changed since you read it")).toBeInTheDocument();
    expect(saved).toEqual(['"7"', { ...slack, enabled: false }]);
    await user.keyboard("{Escape}");

    await user.click(screen.getByRole("button", { name: "Delete ops" }));
    await user.click(await screen.findByRole("button", { name: "Delete" }));
    expect(await screen.findByText("No notifications")).toBeInTheDocument();
  });

  it("won't open a broken file, and says so", async () => {
    server.use(
      http.get(`${API}/notifications`, () => HttpResponse.json({ notifications: [row("ops")] })),
      http.get(`${API}/notifications/ops`, () => HttpResponse.json({ name: "ops", ok: false, last: {}, etag: '"1"', problems: [] })),
    );
    const user = userEvent.setup();
    renderPage();
    await user.click(await screen.findByRole("button", { name: "Edit ops" }));
    expect(await screen.findByText("ops has problems; fix its file first.")).toBeInTheDocument();
  });
});

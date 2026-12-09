import { Button, Input, SettingsSection, Spinner, toast } from "@braedonsaunders/appkit-ui";
import { useState } from "react";
import { Link } from "react-router-dom";
import { ErrorPanel } from "../../../components/feedback";
import { SettingsRow } from "../../../components/SettingsRow";
import { localized, t, tx } from "../../../i18n";
import { apiFetch, errorMessage } from "../../../lib/api";
import { formatNumber } from "../../../lib/format";
import { useAsync } from "../../../lib/hooks";

type Status = {
  connected: boolean;
  needsReconnect?: boolean;
  warning?: string;
  queued?: number;
  backoffUntil?: number;
  lastSent?: number;
};

/** Human text for the delivery warning codes the server reports. */
const WARNINGS = localized<Record<string, string>>(() => ({
  auth_rejected: t("Floppy rejected the stored API token. Paste a new one to reconnect."),
  queue_full: t("The delivery queue is full; some completions were not queued."),
  not_found: t("Floppy could not match a title, so that play was skipped."),
  unreachable: t("Floppy could not be reached. Delivery will retry."),
  bad_address: t(
    "Something other than Floppy answered at the server address. Check it in Integrations.",
  ),
  not_configured: t("Set the Floppy server address in Integrations."),
}));

/**
 * One viewer's Floppy account. The viewer pastes their own API token; the
 * server address and on/off switch live on Integrations › Floppy.
 */
export function ViewerFloppy({ viewerId, ready }: { viewerId: number; ready: boolean }) {
  if (!ready) {
    return (
      <SettingsSection title="Floppy">
        <p className="px-5 py-4 text-sm text-fg-muted">
          {tx("Turn on Floppy in {link} to connect this viewer's account.", {
            link: (
              <Link to="/services/floppy" className="font-medium text-primary hover:underline">
                {t("Integrations")}
              </Link>
            ),
          })}
        </p>
      </SettingsSection>
    );
  }
  return <FloppyAccount viewerId={viewerId} />;
}

function FloppyAccount({ viewerId }: { viewerId: number }) {
  const status = useAsync(
    (signal) => apiFetch<Status>(`/floppy/${viewerId}/status`, { signal }),
    [viewerId],
  );
  const [token, setToken] = useState("");
  const [busy, setBusy] = useState(false);

  const post = (path: string, body?: unknown) =>
    apiFetch<unknown>(`/floppy/${viewerId}/${path}`, {
      method: "POST",
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
  const refresh = async () => status.setData(await apiFetch<Status>(`/floppy/${viewerId}/status`));
  const act = async (fn: () => Promise<void>) => {
    setBusy(true);
    try {
      await fn();
    } catch (e) {
      toast.error(t("Floppy was not updated"), { description: errorMessage(e) });
    } finally {
      setBusy(false);
    }
  };

  if (status.error) return <ErrorPanel error={status.error} onRetry={() => void status.reload()} />;
  if (!status.data) {
    return (
      <div className="py-6 text-center">
        <Spinner size={18} label={t("Loading Floppy")} />
      </div>
    );
  }
  const st = status.data;
  const connected = st.connected && !st.needsReconnect;
  return (
    <SettingsSection
      title="Floppy"
      description={t(
        "Sends what this viewer finishes to Floppy. Nothing is removed from Floppy when a title is marked unwatched here.",
      )}
    >
      <SettingsRow
        title={t("Connection")}
        description={
          st.connected
            ? st.needsReconnect
              ? t("Reconnect required")
              : t("Connected")
            : t("Not connected")
        }
        control={
          st.connected ? (
            <Button
              disabled={busy}
              onClick={() =>
                void act(async () => {
                  await post("disconnect");
                  await refresh();
                  toast.success(t("Floppy disconnected."));
                })
              }
            >
              {t("Disconnect")}
            </Button>
          ) : null
        }
      />
      {!connected ? (
        <SettingsRow
          title={t("API token")}
          description={t(
            "Paste this viewer's API token from Floppy Settings → Access & Tokens. It is stored encrypted and sent only to your Floppy server.",
          )}
          control={
            <div className="flex flex-wrap items-center gap-2">
              <Input
                type="password"
                value={token}
                autoComplete="off"
                placeholder={t("API token")}
                onChange={(e) => setToken(e.target.value)}
              />
              <Button
                disabled={busy || !token.trim()}
                onClick={() =>
                  void act(async () => {
                    await post("connect", { apiToken: token.trim() });
                    setToken("");
                    await refresh();
                    toast.success(t("Floppy account connected."));
                  })
                }
              >
                {t("Connect")}
              </Button>
            </div>
          }
        />
      ) : null}
      {st.queued ? (
        <p className="py-2 text-sm">
          {t("Plays waiting to send: {count}", { count: formatNumber(st.queued) })}
        </p>
      ) : null}
      {st.lastSent ? (
        <p className="py-2 text-sm text-fg-muted">
          {t("Last sent {when}.", { when: new Date(st.lastSent).toLocaleString() })}
        </p>
      ) : null}
      {st.backoffUntil && st.backoffUntil > Date.now() && !st.needsReconnect ? (
        <p className="py-2 text-sm text-fg-muted">
          {t("Delivery paused until {when}.", {
            when: new Date(st.backoffUntil).toLocaleString(),
          })}
        </p>
      ) : null}
      {st.warning ? (
        <p className="py-2 text-sm text-fg-muted">
          {WARNINGS[st.warning] ?? t("A play could not be sent.")}
        </p>
      ) : null}
    </SettingsSection>
  );
}

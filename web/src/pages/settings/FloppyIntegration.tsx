import { SettingsSection } from "@braedonsaunders/appkit-ui";
import type { ReactNode } from "react";
import { localized, t } from "../../i18n";
import { SchemaField, type FieldDef } from "./SchemaForm";

type Obj = Record<string, unknown>;

const FIELDS = localized<FieldDef[]>(() => [
  {
    key: "baseUrl",
    label: t("Floppy server address"),
    kind: "text",
    wide: true,
    placeholder: "http://floppy.lan:8000",
  },
]);

/**
 * The owner's Floppy server (Integrations › Floppy and its setup drawer).
 * The on/off switch is the Integrations overview card; each viewer pastes
 * their own Floppy API token from their Sign-in & devices tab.
 */
export function FloppySettings({
  value,
  onChange,
  errors,
  footer,
}: {
  value: Obj;
  onChange: (next: Obj) => void;
  errors: Record<string, string>;
  footer?: ReactNode;
}) {
  return (
    <SettingsSection
      title={undefined}
      description={t(
        "The address of your Floppy server. Each viewer pastes their own Floppy API token (Floppy Settings → Access & Tokens) from their Sign-in & devices tab.",
      )}
      footer={footer ?? undefined}
    >
      {FIELDS.map((f) => (
        <SchemaField
          key={f.key}
          def={f}
          value={value[f.key]}
          path={`floppy.${f.key}`}
          error={errors[`floppy.${f.key}`]}
          onChange={(v) => onChange({ ...value, [f.key]: v })}
        />
      ))}
    </SettingsSection>
  );
}

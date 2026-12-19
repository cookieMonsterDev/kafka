import { useState, type ReactNode } from 'react';
import { Pencil, Save, Shuffle, Trash2 } from 'lucide-react';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '../ui/alert-dialog';
import { Button } from '../ui/button';
import { Select, SelectContent, SelectGroup, SelectItem, SelectLabel, SelectTrigger, SelectValue } from '../ui/select';
import {
  deletePayloadTemplate,
  listSavedPayloadTemplates,
  renamePayloadTemplate,
  savePayloadTemplate,
  type SavedPayloadTemplate,
} from '../../lib/payload-templates';
import { Tooltip, TooltipContent, TooltipTrigger } from '../ui/tooltip';
import { PAYLOAD_TEMPLATES } from './templates';
import { TemplateNameDialog } from './template-name-dialog';

export interface PayloadTemplatePickerProps {
  readonly currentKey: string;
  readonly currentValue: string;
  readonly onApply: (key: string, value: string) => void;
}

/** An icon-only button whose name is also shown as a tooltip, so a sighted pointer user can tell what it does. */
function IconAction({
  label,
  className,
  disabled = false,
  onClick,
  children,
}: {
  readonly label: string;
  readonly className?: string;
  readonly disabled?: boolean;
  readonly onClick: () => void;
  readonly children: ReactNode;
}) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <Button
          type="button"
          variant="outline"
          size="icon-sm"
          className={className}
          disabled={disabled}
          onClick={onClick}
          aria-label={label}
        >
          {children}
        </Button>
      </TooltipTrigger>
      <TooltipContent>{label}</TooltipContent>
    </Tooltip>
  );
}

type NameDialogRequest = { readonly mode: 'save' } | { readonly mode: 'rename'; readonly id: string };

/** The "use a template" select plus its shuffle/save/rename/delete actions, backed by the built-in templates and whatever the viewer has saved locally. */
export function PayloadTemplatePicker({ currentKey, currentValue, onApply }: PayloadTemplatePickerProps) {
  const [templateId, setTemplateId] = useState<string | null>(null);
  const [savedTemplates, setSavedTemplates] = useState<readonly SavedPayloadTemplate[]>(() =>
    listSavedPayloadTemplates(),
  );
  const [nameDialog, setNameDialog] = useState<NameDialogRequest | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<SavedPayloadTemplate | null>(null);

  const builtInTemplate = PAYLOAD_TEMPLATES.find((entry) => entry.id === templateId);
  const savedTemplate = savedTemplates.find((entry) => entry.id === templateId);

  function applyTemplate(id: string): void {
    const built = PAYLOAD_TEMPLATES.find((entry) => entry.id === id)?.build();
    if (built !== undefined) {
      setTemplateId(id);
      onApply(built.key, built.value);
      return;
    }
    const saved = savedTemplates.find((entry) => entry.id === id);
    if (saved === undefined) return;
    setTemplateId(id);
    onApply(saved.key, saved.value);
  }

  function randomizeTemplate(): void {
    if (builtInTemplate !== undefined) applyTemplate(builtInTemplate.id);
  }

  function saveAsTemplate(label: string): void {
    const saved = savePayloadTemplate({ label, key: currentKey, value: currentValue });
    setSavedTemplates((current) => [...current, saved]);
    setTemplateId(saved.id);
  }

  function removeSavedTemplate(id: string): void {
    deletePayloadTemplate(id);
    setSavedTemplates((current) => current.filter((entry) => entry.id !== id));
    setTemplateId((current) => (current === id ? null : current));
  }

  function renameSavedTemplate(id: string, label: string): void {
    const renamed = renamePayloadTemplate(id, label);
    if (renamed === null) return;
    setSavedTemplates((current) => current.map((entry) => (entry.id === id ? renamed : entry)));
  }

  return (
    <div className="flex w-full min-w-0 flex-wrap items-center gap-2 sm:w-auto">
      <Select value={templateId ?? undefined} onValueChange={applyTemplate}>
        <SelectTrigger size="sm" className="min-w-36 flex-1 sm:w-56 sm:flex-none" aria-label="Payload template">
          <SelectValue placeholder="Use a template…" />
        </SelectTrigger>
        <SelectContent>
          <SelectGroup>
            <SelectLabel>Built-in</SelectLabel>
            {PAYLOAD_TEMPLATES.map((template) => (
              <SelectItem key={template.id} value={template.id}>
                {template.label}
              </SelectItem>
            ))}
          </SelectGroup>
          {savedTemplates.length > 0 && (
            <SelectGroup>
              <SelectLabel>Your templates</SelectLabel>
              {savedTemplates.map((template) => (
                <SelectItem key={template.id} value={template.id}>
                  {template.label}
                </SelectItem>
              ))}
            </SelectGroup>
          )}
        </SelectContent>
      </Select>
      <IconAction
        label="Regenerate from the selected template"
        disabled={builtInTemplate === undefined}
        onClick={randomizeTemplate}
      >
        <Shuffle className="size-4" aria-hidden="true" />
      </IconAction>
      {savedTemplate !== undefined && (
        <>
          <IconAction
            label="Rename this saved template"
            onClick={() => setNameDialog({ mode: 'rename', id: savedTemplate.id })}
          >
            <Pencil className="size-4" aria-hidden="true" />
          </IconAction>
          <IconAction
            label="Delete this saved template"
            className="text-destructive hover:border-destructive/50 hover:bg-destructive/15 hover:text-destructive"
            onClick={() => setDeleteTarget(savedTemplate)}
          >
            <Trash2 className="size-4" aria-hidden="true" />
          </IconAction>
        </>
      )}
      <IconAction label="Save the current payload as a template" onClick={() => setNameDialog({ mode: 'save' })}>
        <Save className="size-4" aria-hidden="true" />
      </IconAction>
      <AlertDialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open) setDeleteTarget(null);
        }}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Delete template?</AlertDialogTitle>
            <AlertDialogDescription>
              “{deleteTarget?.label}” is removed from this browser. This cannot be undone.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel asChild>
              <Button type="button" variant="outline">
                Cancel
              </Button>
            </AlertDialogCancel>
            <AlertDialogAction asChild>
              <Button
                type="button"
                variant="destructive"
                onClick={() => {
                  if (deleteTarget !== null) removeSavedTemplate(deleteTarget.id);
                }}
              >
                Delete
              </Button>
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
      {nameDialog?.mode === 'save' && (
        <TemplateNameDialog
          key="save"
          onOpenChange={(open) => {
            if (!open) setNameDialog(null);
          }}
          title="Save as template"
          description="Stores the current key and value in this browser for reuse later."
          confirmLabel="Save"
          onSubmit={saveAsTemplate}
        />
      )}
      {nameDialog?.mode === 'rename' && (
        <TemplateNameDialog
          key={`rename-${nameDialog.id}`}
          onOpenChange={(open) => {
            if (!open) setNameDialog(null);
          }}
          title="Rename template"
          description="Renames this saved template."
          confirmLabel="Rename"
          initialLabel={savedTemplates.find((entry) => entry.id === nameDialog.id)?.label}
          onSubmit={(label) => renameSavedTemplate(nameDialog.id, label)}
        />
      )}
    </div>
  );
}

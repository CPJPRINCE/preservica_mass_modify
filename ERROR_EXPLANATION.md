# Checkpoint Resume Error - Explanation

## Error Message
```
RuntimeError: Upload row X may have been partially processed. Check Preservica and resolve the checkpoint before resuming: .\Test.xlsx_upload_continue.json
```

## What This Means

The upload process has a **checkpoint/resume system** that allows you to restart interrupted uploads without starting from the beginning. When this error occurs, it means:

1. **A previous upload was interrupted** at row X
2. **The row was marked as "in progress"** (meaning it started processing but didn't complete)
3. **The checkpoint file was saved** with this incomplete state: `Test.xlsx_upload_continue.json`
4. **Now you're trying to resume**, but the system is preventing you from continuing until you manually resolve the incomplete row

## Why This Happens

### The Checkpoint Process

When uploading with checkpoints enabled:

```
START row X
├─ Save checkpoint: position=0, in_progress=TRUE, last_ref=None
├─ Process the row (create asset, upload file, etc.)
├─ [PROCESS INTERRUPTED HERE - e.g., network error, server crash, Ctrl+C]
│  └─ Checkpoint file still has in_progress=TRUE
├─ Save checkpoint: position=1, in_progress=FALSE, last_ref=<created_ref>
└─ COMPLETE
```

If the process stops between the "in progress" checkpoint and the completion checkpoint, the file is left with `in_progress: true`.

## Why The Protection?

The system prevents resuming because **row X might be partially created in Preservica**:

- Asset may exist but not be fully configured
- File may have been uploaded but metadata not applied
- Security/retention settings may not be complete
- Parent folder may not be set correctly

Blindly resuming could:
- ✗ Create duplicate assets
- ✗ Leave incomplete entities
- ✗ Cause API conflicts
- ✗ Corrupt your data structure

## How To Resolve

### Option 1: Force Continue by Clearing In-Progress Flag (Recommended)
The checkpoint file is JSON. You can manually edit it to clear the in-progress flag:

```powershell
# 1. Open the checkpoint file in a text editor
notepad "Test.xlsx_upload_continue.json"
```

The file will look like:
```json
{
  "position": 0,
  "last_ref": null,
  "in_progress": true,      // ← Change this from true to false
  "input_hash": "abc123...",
  "dummy": false
}
```

**Steps:**
1. Change `"in_progress": true` to `"in_progress": false`
2. Save the file
3. Verify that row X was actually completed in Preservica (check if the asset exists)
4. Re-run the upload to continue from row Y:

```powershell
preservica_upload -i Test.xlsx
```

**Benefits:**
- ✅ Preserves all previous progress
- ✅ No duplicate uploads
- ✅ Efficient continuation from where you left off
- ✅ Fast resume without reprocessing completed rows

**When to use this:** If you've verified in Preservica that row X was actually created successfully (even if partially), you know it's safe to continue.

### Option 2: Manually Clean Up and Resume
1. **Check Preservica** for row X's upload reference
2. **Verify the state** of the created entity:
   - Is it complete?
   - Is it partially created?
   - Does it need to be deleted?
3. **Take action**:
   - If complete: Edit checkpoint to set `in_progress: false` and resume (see Option 1)
   - If incomplete: Delete the entity from Preservica → delete checkpoint file → restart from row X
   - If corrupt: Delete both → start fresh

**When to use this:** If you need to verify or clean up the state before resuming.

### Option 3: Restart From Scratch
```powershell
# Delete the checkpoint file to start fresh
Remove-Item "Test.xlsx_upload_continue.json"

# Re-run the upload from row X
preservica_upload -i Test.xlsx
```

**Downside:** You'll re-process all previous rows, which will:
- Duplicate uploads already created
- Create duplicate assets in Preservica
- Waste time and bandwidth

**When to use this:** Only if you're unsure about the state and want a clean slate. Otherwise, avoid this option as it creates duplicates.

## Why This Happened With The Recent Fix

You were running the upload, and **row X failed with the "Security descriptor is empty" error**. Because the error occurred after the checkpoint was marked `in_progress=true` but before it was marked `in_progress=false`, the checkpoint was left in this unsafe state.

Now that we've fixed the security descriptor issue, **the recommended approach is:**

1. **Quick check in Preservica:** Did row X's upload actually complete successfully?
2. **If yes:** Manually edit `Test.xlsx_upload_continue.json` to set `in_progress: false` (Option 1)
3. **Re-run the upload** to continue from row Y
without losing progress

This allows proper continuation and avoids creating duplicate assets.

## Best Practice Going Forward

If you encounter upload errors:

1. **Don't panic** - the checkpoint system is protecting your data
2. **Check Preservica** for the incomplete row
3. **Resolve it manually** before resuming
4. This prevents data corruption and duplicates

## To Disable Checkpoints (Not Recommended)

```powershell
preservica_upload -i Test.xlsx --disable-continue
```

**Warning:** You'll lose resume capability and restart every time, which is inefficient for large uploads.

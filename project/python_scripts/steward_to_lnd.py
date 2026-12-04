"""Stream accepted steward files into the task's typed, upload-attributed landing batch."""

from pathlib import Path

from etl_craft.scripting import ScriptResult, UploadReader


def run(task):
    task.logger.info("reading %d accepted steward upload(s)", len(task.uploads))

    def rows():
        for upload in task.uploads:
            task.logger.info("upload %s", upload.upload_id)
            # FILE_VALIDATION already checked the extension against the pipeline format.
            file_format = Path(upload.file_name).suffix[1:].upper()
            stream = UploadReader(upload, file_format).rows(
                schema={
                    "LOCKED": bool,
                    "is_active": bool,
                    "first_contact_resolution": bool,
                }
            )
            header = next(stream)
            for values in stream:
                row = {
                    name.lower(): value
                    for name, value in zip(header, values, strict=True)
                }
                row.setdefault("locked", None)
                yield row | {"upload_id": upload.upload_id}

    count = task.replace_landing(rows())
    task.logger.info("landed %d row(s)", count)
    return ScriptResult(count)

import test from "node:test"
import assert from "node:assert/strict"
import { DeleteObjectsCommand, ListObjectsV2Command, type S3Client } from "@aws-sdk/client-s3"
import { createDeleteTaskHelpers } from "../../lib/delete-task"

test("folder deletion rejects partial DeleteObjects failures", async () => {
  const client = {
    send: async (command: unknown) => {
      if (command instanceof ListObjectsV2Command) {
        return { Contents: [{ Key: "folder/locked.txt" }], IsTruncated: false }
      }
      if (command instanceof DeleteObjectsCommand) {
        return {
          Errors: [{ Key: "folder/locked.txt", Code: "AccessDenied", Message: "Object is locked" }],
        }
      }
      throw new Error("Unexpected command")
    },
  }
  const { folderHandler, createFolderDeleteTask } = createDeleteTaskHelpers(client as unknown as S3Client)
  const task = createFolderDeleteTask("folder/", "bucket")

  await assert.rejects(folderHandler.perform(task), /Object is locked/)
  // 失败发生在删除阶段：统计已完成（进度 > 0），但删除未完成（进度 < 100）。
  assert.ok(task.progress > 0 && task.progress < 100)
})

test("folder deletion updates progress and subInfo across pages", async () => {
  const client = {
    send: async (command: unknown) => {
      if (command instanceof ListObjectsV2Command) {
        const input = command.input as { ContinuationToken?: string }
        if (input.ContinuationToken) {
          return { Contents: [{ Key: "folder/c" }], IsTruncated: false }
        }
        return {
          Contents: [{ Key: "folder/a" }, { Key: "folder/b" }],
          IsTruncated: true,
          NextContinuationToken: "next",
        }
      }
      if (command instanceof DeleteObjectsCommand) {
        return {}
      }
      throw new Error("Unexpected command")
    },
  }
  const { folderHandler, createFolderDeleteTask } = createDeleteTaskHelpers(client as unknown as S3Client)
  const task = createFolderDeleteTask("folder/", "bucket")

  await folderHandler.perform(task)
  assert.equal(task.progress, 100)
  assert.equal(task.subInfo, "3/3")
})

test("folder deletion retries 503 errors at most once", () => {
  const { folderHandler, createFolderDeleteTask } = createDeleteTaskHelpers({} as unknown as S3Client)
  const serviceUnavailable = new Error("The service is unavailable. Please retry.")

  const freshTask = createFolderDeleteTask("folder/", "bucket")
  assert.equal(folderHandler.shouldRetry?.(freshTask, serviceUnavailable), true)

  freshTask.retryCount = 1
  assert.equal(folderHandler.shouldRetry?.(freshTask, serviceUnavailable), false)
})

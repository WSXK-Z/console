import {
  DeleteObjectCommand,
  DeleteObjectsCommand,
  ListObjectsV2Command,
  ListObjectVersionsCommand,
  S3Client,
} from "@aws-sdk/client-s3"
import { decodeS3UrlEncodedObjectList, decodeS3UrlEncodedObjectVersions } from "./s3-object-encoding"
import { getServiceErrorMessage } from "./error-handler"
import type { ManagedTask, TaskHandler, TaskLifecycleStatus } from "./task-manager"
import { createTaskId } from "./task-id"

export type DeleteStatus = "pending" | "running" | "completed" | "failed" | "canceled"

export interface DeleteTask extends ManagedTask<DeleteStatus> {
  kind: "delete"
  key: string
  bucketName: string
  prefix?: string
  versionId?: string
  forceDelete?: boolean
  actionLabel: string
  displayName: string
  subInfo: string
}

export interface FolderDeleteTask extends ManagedTask<DeleteStatus> {
  kind: "delete-folder"
  bucketName: string
  prefix: string
  forceDelete?: boolean
  actionLabel: string
  displayName: string
  subInfo: string
}

export type AnyDeleteTask = DeleteTask | FolderDeleteTask

export interface DeleteTaskConfig {
  maxRetries?: number
  retryDelay?: number
}

export interface DeleteTaskHelpers {
  handler: TaskHandler<DeleteTask>
  folderHandler: TaskHandler<FolderDeleteTask>
  createTasks: (
    keys: string[],
    bucketName: string,
    prefix?: string,
    options?: { forceDelete?: boolean },
  ) => DeleteTask[]
  createVersionedTasks: (
    items: { key: string; versionId?: string }[],
    bucketName: string,
    prefix?: string,
    options?: { forceDelete?: boolean },
  ) => DeleteTask[]
  createFolderDeleteTask: (prefix: string, bucketName: string, options?: { forceDelete?: boolean }) => FolderDeleteTask
}

const lifecycle: TaskLifecycleStatus<DeleteStatus> = {
  pending: "pending",
  running: "running",
  completed: "completed",
  failed: "failed",
  canceled: "canceled",
}

function assertDeleteObjectsSucceeded(errors: { Key?: string; Code?: string; Message?: string }[] | undefined) {
  if (!errors?.length) return
  const first = errors[0]
  const target = first?.Key ? ` for ${first.Key}` : ""
  throw new Error(first?.Message || first?.Code || `Failed to delete ${errors.length} object(s)${target}`)
}

function attachForceDeleteHeader(command: DeleteObjectCommand | DeleteObjectsCommand) {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  ;(command.middlewareStack.add as any)(
    (next: (args: unknown) => Promise<unknown>) => async (args: { request?: { headers?: Record<string, string> } }) => {
      if (args?.request?.headers) {
        args.request.headers["X-Rustfs-Force-Delete"] = "true"
      }
      return next(args)
    },
    { step: "build", name: "forceDeleteMiddleware", tags: ["FORCE_DELETE"] },
  )
}

function decodeUrlValue(value: string | undefined): string | undefined {
  if (value == null) return value
  try {
    return decodeURIComponent(value)
  } catch {
    return value
  }
}

function toFriendlyError(error: unknown): Error {
  const raw = error instanceof Error ? error : new Error(String(error ?? "Unknown error"))
  const friendly = getServiceErrorMessage(error)
  if (friendly && friendly !== raw.message) {
    const wrapped = new Error(friendly, { cause: raw })
    wrapped.name = raw.name || "S3ServiceError"
    return wrapped
  }
  return raw
}

export function createDeleteTaskHelpers(s3Client: S3Client, config: DeleteTaskConfig = {}): DeleteTaskHelpers {
  const maxRetries = config.maxRetries ?? 3
  const retryDelay = config.retryDelay ?? 1000

  const perform: TaskHandler<DeleteTask>["perform"] = async (task) => {
    const { key, bucketName, prefix, versionId, forceDelete } = task
    const abortController = new AbortController()
    task.abortController = abortController

    const command = new DeleteObjectCommand({
      Bucket: bucketName,
      Key: (prefix ?? "") + key,
      ...(versionId ? { VersionId: versionId } : {}),
    })

    if (forceDelete) attachForceDeleteHeader(command)

    try {
      await s3Client.send(command, { abortSignal: abortController.signal })
    } catch (error) {
      throw toFriendlyError(error)
    }
    task.progress = 100
  }

  const performFolder: TaskHandler<FolderDeleteTask>["perform"] = async (task) => {
    const { bucketName, prefix, forceDelete } = task
    const abortController = new AbortController()
    task.abortController = abortController
    const signal = abortController.signal

    const listObjects = async (continuationToken?: string) => {
      try {
        const data = await s3Client.send(
          new ListObjectsV2Command({
            Bucket: bucketName,
            Prefix: prefix,
            ContinuationToken: continuationToken,
            EncodingType: "url",
          }),
          { abortSignal: signal },
        )
        decodeS3UrlEncodedObjectList(data)
        return data
      } catch (error) {
        throw toFriendlyError(error)
      }
    }

    const listVersions = async (keyMarker?: string, versionIdMarker?: string) => {
      try {
        const data = await s3Client.send(
          new ListObjectVersionsCommand({
            Bucket: bucketName,
            Prefix: prefix,
            KeyMarker: keyMarker,
            VersionIdMarker: versionIdMarker,
            EncodingType: "url",
          }),
          { abortSignal: signal },
        )
        decodeS3UrlEncodedObjectVersions(data)
        return data
      } catch (error) {
        throw toFriendlyError(error)
      }
    }

    const deleteBatch = async (objects: { Key: string; VersionId?: string }[]) => {
      const command = new DeleteObjectsCommand({
        Bucket: bucketName,
        Delete: { Objects: objects, Quiet: true },
      })
      if (forceDelete) attachForceDeleteHeader(command)
      try {
        const result = await s3Client.send(command, { abortSignal: signal })
        assertDeleteObjectsSucceeded(result.Errors)
      } catch (error) {
        throw toFriendlyError(error)
      }
    }

    // 第一阶段：先只读统计待删除对象总数，用于驱动删除进度的准确计算。
    let totalCount = 0
    if (forceDelete) {
      let isTruncated = true
      let keyMarker: string | undefined
      let versionIdMarker: string | undefined
      while (isTruncated) {
        const data = await listVersions(keyMarker, versionIdMarker)
        totalCount += (data.Versions?.length ?? 0) + (data.DeleteMarkers?.length ?? 0)
        isTruncated = data.IsTruncated ?? false
        keyMarker = decodeUrlValue(data.NextKeyMarker)
        versionIdMarker = decodeUrlValue(data.NextVersionIdMarker)
      }
    } else {
      let isTruncated = true
      let continuationToken: string | undefined
      while (isTruncated) {
        const data = await listObjects(continuationToken)
        totalCount += data.Contents?.length ?? 0
        isTruncated = data.IsTruncated ?? false
        continuationToken = decodeUrlValue(data.NextContinuationToken)
      }
    }

    task.progress = 10

    let deletedCount = 0
    const updateProgress = () => {
      task.progress = totalCount > 0 ? Math.min(99, Math.round(10 + (deletedCount / totalCount) * 89)) : 99
      task.subInfo = `${deletedCount}/${totalCount}`
    }

    // 第二阶段：分页列出并批量删除，每批更新进度与已删除数量。
    if (forceDelete) {
      let isTruncated = true
      let keyMarker: string | undefined
      let versionIdMarker: string | undefined
      while (isTruncated) {
        const data = await listVersions(keyMarker, versionIdMarker)
        const objectsToDelete: { Key: string; VersionId?: string }[] = []
        data.Versions?.forEach((v) => {
          if (v.Key) objectsToDelete.push({ Key: v.Key, VersionId: v.VersionId })
        })
        data.DeleteMarkers?.forEach((m) => {
          if (m.Key) objectsToDelete.push({ Key: m.Key, VersionId: m.VersionId })
        })
        if (objectsToDelete.length > 0) {
          await deleteBatch(objectsToDelete)
          deletedCount += objectsToDelete.length
          updateProgress()
        }
        isTruncated = data.IsTruncated ?? false
        keyMarker = decodeUrlValue(data.NextKeyMarker)
        versionIdMarker = decodeUrlValue(data.NextVersionIdMarker)
      }
    } else {
      let isTruncated = true
      let continuationToken: string | undefined
      while (isTruncated) {
        const data = await listObjects(continuationToken)
        const objectsToDelete = (data.Contents ?? []).filter((item) => item.Key).map((item) => ({ Key: item.Key! }))
        if (objectsToDelete.length > 0) {
          await deleteBatch(objectsToDelete)
          deletedCount += objectsToDelete.length
          updateProgress()
        }
        isTruncated = data.IsTruncated ?? false
        continuationToken = decodeUrlValue(data.NextContinuationToken)
      }
    }
    task.progress = 100
  }

  const shouldRetry = (task: DeleteTask | FolderDeleteTask, error: unknown) => {
    if (task.status === lifecycle.canceled) return false
    if ((task.retryCount ?? 0) >= maxRetries) return false
    const errorMessage = String((error as Error)?.message ?? "").toLowerCase()
    const nonRetryableErrors = ["access denied", "forbidden", "invalid credentials", "bucket not found", "no such key"]
    if (nonRetryableErrors.some((msg) => errorMessage.includes(msg))) return false

    // rustfs 在自愈/深度扫描时会因对象锁竞争对删除请求返回 503（约 5 秒超时）。
    // Message 形如 “The service is unavailable. Please retry.”，Code 为 ServiceUnavailable，故用 “unavailable” 匹配。
    // 对这种“服务端繁忙”错误最多重试 1 次，避免长时间“假死”，尽快暴露真实失败原因。
    const serverBusy = errorMessage.includes("unavailable") || errorMessage.includes("503")
    if (serverBusy && (task.retryCount ?? 0) >= 1) return false
    return true
  }

  const handler: TaskHandler<DeleteTask> = {
    lifecycle,
    perform,
    shouldRetry,
    isCanceledError: (error) =>
      (error as Error)?.name === "AbortError" || String((error as Error)?.message ?? "").includes("canceled"),
    maxRetries,
    retryDelay,
  }

  const folderHandler: TaskHandler<FolderDeleteTask> = {
    lifecycle,
    perform: performFolder,
    shouldRetry,
    isCanceledError: (error) =>
      (error as Error)?.name === "AbortError" || String((error as Error)?.message ?? "").includes("canceled"),
    maxRetries,
    retryDelay,
  }

  const createTasksFromItems = (
    items: { key: string; versionId?: string; forceDelete?: boolean }[],
    bucketName: string,
    prefix?: string,
  ): DeleteTask[] =>
    items.map((item) => ({
      id: createTaskId(`${item.key}-${item.versionId ?? "latest"}`),
      kind: "delete" as const,
      key: item.key,
      versionId: item.versionId,
      forceDelete: item.forceDelete,
      status: lifecycle.pending,
      progress: 0,
      bucketName,
      prefix: prefix ?? "",
      actionLabel: "Delete",
      displayName: item.key,
      subInfo: item.versionId ? `Version: ${item.versionId}` : "",
      error: undefined,
      abortController: undefined,
      retryCount: 0,
    }))

  const createTasks = (keys: string[], bucketName: string, prefix?: string, options?: { forceDelete?: boolean }) =>
    createTasksFromItems(
      keys.map((key) => ({ key, forceDelete: options?.forceDelete })),
      bucketName,
      prefix,
    )

  const createVersionedTasks = (
    items: { key: string; versionId?: string }[],
    bucketName: string,
    prefix?: string,
    options?: { forceDelete?: boolean },
  ) =>
    createTasksFromItems(
      items.map((item) => ({ ...item, forceDelete: options?.forceDelete })),
      bucketName,
      prefix,
    )

  const createFolderDeleteTask = (
    prefix: string,
    bucketName: string,
    options?: { forceDelete?: boolean },
  ): FolderDeleteTask => ({
    id: createTaskId(prefix),
    kind: "delete-folder" as const,
    bucketName,
    prefix,
    forceDelete: options?.forceDelete,
    status: lifecycle.pending,
    progress: 0,
    actionLabel: "Delete Folder",
    displayName: prefix,
    subInfo: options?.forceDelete ? "Deleting all versions" : "Recursive delete",
    error: undefined,
    abortController: undefined,
    retryCount: 0,
  })

  return { handler, folderHandler, createTasks, createVersionedTasks, createFolderDeleteTask }
}

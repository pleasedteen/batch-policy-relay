// 三端共享的类型定义

/** 通道当前规格：每包记录数 */
export interface Spec {
  batchSize: number;
}

/** 转发服务记录 */
export interface RecordRow {
  id: number;
  channel: string;
  seq: number;
  clientKey: string | null;
  payload: string;
}

/** 在途/历史包的生命周期状态 */
export type PacketState = 'inflight' | 'superseded' | 'acked';

export interface PacketRow {
  id: number;
  packetKey: string;
  channel: string;
  specVersion: number;
  /** 包内记录 seq，升序、连续 */
  seqs: string; // JSON number[]
  firstSeq: number;
  lastSeq: number;
  state: PacketState;
  attempts: number;
  nextSendAt: number;
  lastError: string | null;
  createdAt: number;
  updatedAt: number;
}

/** 接收端整包收下的记录 */
export interface AcceptedRecord {
  channel: string;
  seq: number;
  packetKey: string;
  payload: string;
  acceptedAt: number;
}

/** 发布批次中的单项（一个通道一条） */
export interface BatchItem {
  id: number;
  batchId: number;
  channel: string;
  fromSpec: number | null;
  toSpec: number;
  state: 'pending' | 'switching' | 'done' | 'failed';
  attempts: number;
  lastError: string | null;
  updatedAt: number;
}

export interface BatchRow {
  id: number;
  kind: 'publish' | 'rollback';
  groupName: string;
  state: 'pending' | 'running' | 'paused' | 'done' | 'failed';
  createdAt: number;
  updatedAt: number;
}

/** 通用 HTTP 响应包壳 */
export interface ApiOk<T> {
  ok: true;
  data: T;
}
export interface ApiErr {
  ok: false;
  error: string;
}
export type ApiResp<T> = ApiOk<T> | ApiErr;

/**
 * 合并投递（shipment）中单个逻辑包的回执。
 * 发送端只据 packetAccepted===true 清理对应包；buffered/坏包都保持在途。
 */
export interface PacketReceipt {
  packetKey: string;
  duplicate: boolean;
  newlyAccepted: number;
  watermark: number;
  packetAccepted: boolean;
  /** 坏包等原因被接收端拒收（同批其他包不受影响，仍整包入账） */
  error?: string;
}

/** 一次合并投递请求的响应：逐包回执，顺序与请求内包顺序无关，按 packetKey 对应 */
export interface ShipmentAck {
  results: PacketReceipt[];
}

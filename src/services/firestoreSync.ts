import {
  getFirestore,
  initializeFirestore,
  doc,
  setDoc,
  getDoc,
  onSnapshot,
  Unsubscribe,
} from 'firebase/firestore';
import { initializeApp, getApps, getApp } from 'firebase/app';
import firebaseConfig from '../../firebase-applet-config.json';
import { Transaction, Account, Budget, GoogleSheetFile } from '../types';

// Initialize Firebase & Firestore with long-polling auto-detection for maximum mobile network compatibility
const app = getApps().length === 0 ? initializeApp(firebaseConfig) : getApp();
export const db = (() => {
  try {
    return initializeFirestore(app, {
      experimentalAutoDetectLongPolling: true,
    });
  } catch {
    return getFirestore(app);
  }
})();

export interface UserFinancialData {
  transactions: Transaction[];
  accounts: Account[];
  budgets?: Record<string, Budget>;
  activeSheet?: GoogleSheetFile | null;
  roomName?: string;
  updatedAt?: string;
  lastUpdatedTimestamp?: number;
  lastPing?: number;
  lastPingFrom?: string;
}

// 移除所有 undefined 值以符合 Firestore 要求
function sanitizeForFirestore<T>(data: T): T {
  return JSON.parse(
    JSON.stringify(data, (_, value) => {
      if (value === undefined) return null;
      return value;
    })
  );
}

// 全域同步狀態與錯誤監聽器
type SyncStatusListener = (status: {
  connected: boolean;
  lastError: string | null;
  lastSyncTime: string | null;
  serverDocExists: boolean;
}) => void;

let currentSyncStatus = {
  connected: true,
  lastError: null as string | null,
  lastSyncTime: null as string | null,
  serverDocExists: false,
};

const syncListeners: Set<SyncStatusListener> = new Set();

export const subscribeSyncStatus = (listener: SyncStatusListener) => {
  syncListeners.add(listener);
  listener(currentSyncStatus);
  return () => syncListeners.delete(listener);
};

function updateSyncStatus(patch: Partial<typeof currentSyncStatus>) {
  currentSyncStatus = { ...currentSyncStatus, ...patch };
  syncListeners.forEach((l) => l(currentSyncStatus));
}

// 傳送即時連線測試信號 (Ping)
export const sendRoomPing = async (roomId: string, senderName: string = '未知設備') => {
  const cleanRoomId = roomId.trim() || 'main';
  try {
    const roomDocRef = doc(db, 'shared_ledgers', cleanRoomId);
    await setDoc(
      roomDocRef,
      {
        lastPing: Date.now(),
        lastPingFrom: senderName,
        updatedAt: new Date().toISOString(),
      },
      { merge: true }
    );
    updateSyncStatus({ connected: true, lastError: null, lastSyncTime: new Date().toLocaleTimeString('zh-TW') });
    return true;
  } catch (err: any) {
    console.error('Failed to send room ping:', err);
    updateSyncStatus({ connected: false, lastError: err?.message || '傳送信號失敗' });
    return false;
  }
};

// 監聽共享帳本 / 網址共編房間變更 (知道網址即可即時跨裝置多人共編)
export const subscribeSharedRoomFinancials = (
  roomId: string,
  onData: (data: UserFinancialData | null) => void,
  onError?: (err: Error) => void
): Unsubscribe => {
  const cleanRoomId = roomId.trim() || 'main';
  const roomDocRef = doc(db, 'shared_ledgers', cleanRoomId);

  return onSnapshot(
    roomDocRef,
    (snapshot) => {
      updateSyncStatus({
        connected: true,
        lastError: null,
        serverDocExists: snapshot.exists(),
        lastSyncTime: new Date().toLocaleTimeString('zh-TW'),
      });

      if (snapshot.exists()) {
        const data = snapshot.data() as UserFinancialData;
        onData(data);
      } else {
        onData(null);
      }
    },
    (error) => {
      console.warn(`Firestore shared room (${cleanRoomId}) real-time sync error:`, error);
      updateSyncStatus({ connected: false, lastError: error.message });
      if (onError) onError(error);
    }
  );
};

// 監聽個人雲端資料變更 (需登入)
export const subscribeUserFinancials = (
  uid: string,
  onData: (data: UserFinancialData | null) => void,
  onError?: (err: Error) => void
): Unsubscribe => {
  const userDocRef = doc(db, 'users', uid);

  return onSnapshot(
    userDocRef,
    (snapshot) => {
      if (snapshot.exists()) {
        const data = snapshot.data() as UserFinancialData;
        onData(data);
      } else {
        onData(null);
      }
    },
    (error) => {
      console.warn('Firestore user real-time sync error:', error);
      if (onError) onError(error);
    }
  );
};

// 讀取單次共享房間資料 (強制拉取最新狀態)
export const fetchSharedRoomFinancials = async (
  roomId: string
): Promise<UserFinancialData | null> => {
  try {
    const cleanRoomId = roomId.trim() || 'main';
    const roomDocRef = doc(db, 'shared_ledgers', cleanRoomId);
    const snapshot = await getDoc(roomDocRef);
    if (snapshot.exists()) {
      return snapshot.data() as UserFinancialData;
    }

    // Fallback: 檢查舊子路徑
    const subDocRef = doc(db, 'shared_ledgers', cleanRoomId, 'data', 'financials');
    const subSnapshot = await getDoc(subDocRef);
    if (subSnapshot.exists()) {
      return subSnapshot.data() as UserFinancialData;
    }

    return null;
  } catch (error) {
    console.error(`Failed to fetch room (${roomId}) financials from Firestore:`, error);
    return null;
  }
};

// 讀取單次個人雲端資料
export const fetchUserFinancials = async (
  uid: string
): Promise<UserFinancialData | null> => {
  try {
    const userDocRef = doc(db, 'users', uid);
    const snapshot = await getDoc(userDocRef);
    if (snapshot.exists()) {
      return snapshot.data() as UserFinancialData;
    }
    return null;
  } catch (error) {
    console.error('Failed to fetch user financials from Firestore:', error);
    return null;
  }
};

// 儲存資料至共享房間 (多人跨裝置即時共編)
export const syncFinancialsToSharedRoom = async (
  roomId: string,
  data: Partial<UserFinancialData>
) => {
  const cleanRoomId = roomId.trim() || 'main';
  try {
    const roomDocRef = doc(db, 'shared_ledgers', cleanRoomId);
    const sanitized = sanitizeForFirestore({
      transactions: data.transactions || [],
      accounts: data.accounts || [],
      budgets: data.budgets || {},
      activeSheet: data.activeSheet ?? null,
      roomName: data.roomName || cleanRoomId,
      updatedAt: new Date().toISOString(),
      lastUpdatedTimestamp: Date.now(),
    });
    await setDoc(roomDocRef, sanitized, { merge: true });
    updateSyncStatus({ connected: true, lastError: null, lastSyncTime: new Date().toLocaleTimeString('zh-TW'), serverDocExists: true });
    return true;
  } catch (error: any) {
    console.error(`Failed to sync financials to shared room (${cleanRoomId}):`, error);
    updateSyncStatus({ connected: false, lastError: error?.message || '雲端寫入失敗' });
    return false;
  }
};

// 儲存資料至個人雲端 (需登入)
export const syncFinancialsToCloud = async (
  uid: string,
  data: Partial<UserFinancialData>
) => {
  if (!uid) return;
  try {
    const userDocRef = doc(db, 'users', uid);
    const sanitized = sanitizeForFirestore({
      transactions: data.transactions || [],
      accounts: data.accounts || [],
      budgets: data.budgets || {},
      activeSheet: data.activeSheet ?? null,
      updatedAt: new Date().toISOString(),
      lastUpdatedTimestamp: Date.now(),
    });
    await setDoc(userDocRef, sanitized, { merge: true });
    return true;
  } catch (error) {
    console.error('Failed to sync financials to Firestore cloud:', error);
    return false;
  }
};




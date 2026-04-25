export interface EventSample {
  observedAt: string;
  eventType: string;
  orderId: string;
  userId: string;
  summary: string;
}

export interface FraudDecisionSample {
  observedAt: string;
  orderId: string;
  userId: string;
  score: number;
  decision: 'ALLOW' | 'DELAY' | 'REJECT' | 'THROTTLE' | string;
}

export interface AnalyticsSnapshot {
  generatedAt: string;
  totalEvents: number;
  orderRequested: number;
  fraudAllowed: number;
  fraudDelayed: number;
  fraudRejected: number;
  fraudThrottled: number;
  inventoryReserved: number;
  inventoryFailed: number;
  paymentProcessed: number;
  paymentFailed: number;
  orderCompleted: number;
  orderCancelled: number;
  successRate: number;
  cancellationRate: number;
  averageFraudScore: number;
  eventCounts: Record<string, number>;
  fraudDecisions: FraudDecisionSample[];
  recentEvents: EventSample[];
}

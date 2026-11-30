/**
 * Abstract base class defining the payment gateway interface.
 * All gateway implementations must extend this and implement every method.
 * This enables the adapter pattern — swap gateways without touching business logic.
 */

//IS BASEGATEWAY ME VO SAARE FUNCTIONS DECLARED HAI JINKA HMARE PAYMENT SERVICE KO NEED PAD SKTI HAI TO COMPLETE THE PAYMENT
//TO AGAR MULTIPLE PAYMENT SERVICE PRESENT HAI TO(RAZORPAY/STRIPE ETC) TO VO IS ABSTACT CLASS KO INHERIT KR SKTE HAI HAI AND USE ALL THE METHODS DECLARED HERE
              //abhi to we have used only on payment gateway which is razorpay(same folder me dekho we have razopay.gateway.js if we want to integrate stripe gateway as well we will create another file named stripe.gateway.js which will consist of code setting up stripe's payment gateway)
              //this BaseGateway is an abstract class which means yha pr bs methods defined hongi and then muultiple gateways can use and define these methods(as per each gateway's need coz har payment gaeway ka apna request format,response format hota hai) by inheriting this BaseGateway abstract class
class BaseGateway {
     constructor(providerName) {
          if (new.target === BaseGateway) {
               throw new Error('BaseGateway is abstract and cannot be instantiated directly');
          }
          this.providerName = providerName;
     }

     /**
      * Create a payment order with the gateway.
      * @param {number} amount - Amount in base currency (e.g., INR, not paise)
      * @param {string} currency - Currency code (e.g., "INR")
      * @param {string} receipt - Unique receipt/reference ID (typically bookingId)
      * @param {object} notes - Additional metadata
      * @returns {Promise<{ gatewayOrderId: string, amount: number, currency: string, receipt: string, rawResponse: object }>}
      */
     async createOrder(amount, currency, receipt, notes = {}) {
          throw new Error('createOrder() must be implemented by gateway');
     }

     /**
      * Verify a payment signature (client-side verification after checkout).
      * @param {string} orderId - Gateway order ID
      * @param {string} paymentId - Gateway payment ID
      * @param {string} signature - Signature from client
      * @returns {boolean}
      */
     verifyPaymentSignature(orderId, paymentId, signature) {
          throw new Error('verifyPaymentSignature() must be implemented by gateway');
     }

     /**
      * Verify a webhook signature from the gateway.
      * @param {string|Buffer} rawBody - Raw request body
      * @param {string} signature - Signature from webhook header
      * @returns {boolean}
      */
     verifyWebhookSignature(rawBody, signature) {
          throw new Error('verifyWebhookSignature() must be implemented by gateway');
     }

     /**
      * Fetch payment details from gateway.
      * @param {string} paymentId - Gateway payment ID
      * @returns {Promise<{ status: string, amount: number, method: string, rawResponse: object }>}
      */
     async fetchPayment(paymentId) {
          throw new Error('fetchPayment() must be implemented by gateway');
     }

     /**
      * Initiate a refund.
      * @param {string} paymentId - Gateway payment ID to refund
      * @param {number} amount - Refund amount in base currency
      * @param {object} notes - Additional metadata
      * @returns {Promise<{ gatewayRefundId: string, status: string, amount: number, rawResponse: object }>}
      */
     async initiateRefund(paymentId, amount, notes = {}) {
          throw new Error('initiateRefund() must be implemented by gateway');
     }

     /**
      * Fetch refund details from gateway.
      * @param {string} paymentId - Gateway payment ID
      * @param {string} refundId - Gateway refund ID
      * @returns {Promise<{ status: string, amount: number, rawResponse: object }>}
      */
     async fetchRefund(paymentId, refundId) {
          throw new Error('fetchRefund() must be implemented by gateway');
     }
}

module.exports = BaseGateway;

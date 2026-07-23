
# platform-event-subscription


#subscribe_platform_event_same_org:
    To subscribe platform event within same org, trigger (ObjectSyncEventTrigger) is implemented .
    To validate the solution, create source record in the org and in near real time the corresponding target record gets generated as well. 
  Note: make sure the trigger code is not disabled/commented before validating the results.
  Link: 
    source: https://orgfarm-5c2962c0e2-dev-ed.develop.lightning.force.com/lightning/o/Source_Object__c/list
    target: https://orgfarm-5c2962c0e2-dev-ed.develop.lightning.force.com/lightning/o/Target_Object__c/list


#subscribe_platform_event_cross_org:
    The events from one org cann't be directly subscribed in the another org. Hence, the subscription has to be hosted in external application or middleware (refer subscribe_platform_event_cross_org.py) 
    To validate the solution, update the source record in one org and in near real time, the target record in another org gets updated as well.
    Note: For demo purpose, single org is considered as both source and target and target record creation happens through the same org subscription and target record updation happens through the cross org subscription.

    reference:
        https://developer.salesforce.com/docs/platform/pub-sub-api/guide/qs-python-quick-start.md

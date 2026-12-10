package com.phonepe.platform.es.client.exception;


public class InvalidHostException extends RuntimeException{

    public InvalidHostException(String errorMessage){
        super(errorMessage);
    }
}
